"""
Build the documentation with pdoc into `site/`. Needs Python 3.12 or newer.

pdoc renders one page per Python module. This script adds the Markdown guides as pages of their own, prepares the two
packages so that pdoc can read them, and fails when the result contains a broken link or leftover markup.
"""

import ast
import importlib
import posixpath
import re
import shutil
import sys
import types
import typing
import warnings
from collections.abc import Iterator
from html.parser import HTMLParser
from pathlib import Path

import pdoc.doc
import pdoc.render
import pdoc.search
from pdoc.render_helpers import markdown_extensions, relative_link

ROOT = Path(__file__).resolve().parent.parent
SITE = ROOT / "site"

# Modules with an API page, and the folder that relative links in their docstrings start from.
API = {
    "httpx2": ROOT / "docs",
    "httpx2.websockets": ROOT / "docs",
    "httpcore2": ROOT / "src/httpcore2/docs",
}
PACKAGES = ("httpx2", "httpcore2")

# The menu: Markdown files, and modules for the API pages. Every guide must be listed. Titles come from the files.
MENU = {
    "Get started": ["docs/index.md", "docs/quickstart.md", "docs/migration.md"],
    "Advanced": [
        "docs/advanced/clients.md",
        "docs/advanced/authentication.md",
        "docs/advanced/ssl.md",
        "docs/advanced/proxies.md",
        "docs/advanced/timeouts.md",
        "docs/advanced/resource-limits.md",
        "docs/advanced/event-hooks.md",
        "docs/advanced/transports.md",
        "docs/advanced/text-encodings.md",
        "docs/advanced/extensions.md",
        "docs/advanced/emscripten.md",
    ],
    "Guides": [
        "docs/async.md",
        "docs/http2.md",
        "docs/logging.md",
        "docs/sse.md",
        "docs/websockets.md",
        "docs/compatibility.md",
        "docs/troubleshooting.md",
    ],
    "API reference": [
        "httpx2",
        "httpx2.websockets",
        "httpcore2",
        "docs/exceptions.md",
        "docs/environment_variables.md",
    ],
    "HTTPCore 2": [
        "src/httpcore2/docs/index.md",
        "src/httpcore2/docs/quickstart.md",
        "src/httpcore2/docs/requests-responses-urls.md",
        "src/httpcore2/docs/connection-pools.md",
        "src/httpcore2/docs/proxies.md",
        "src/httpcore2/docs/http2.md",
        "src/httpcore2/docs/async.md",
        "src/httpcore2/docs/network-backends.md",
        "src/httpcore2/docs/extensions.md",
        "src/httpcore2/docs/logging.md",
        "src/httpcore2/docs/exceptions.md",
    ],
    "Community": [
        "docs/third_party_packages.md",
        "docs/contributing.md",
        "THREAT_MODEL.md",
        "docs/code_of_conduct.md",
    ],
}

# pdoc cannot resolve these annotations: `_typeshed` exists only for type checkers, the other one is private to AnyIO.
EXPECTED_WARNINGS = re.compile(r"_typeshed|WSGIApplication|anyio\.AsyncContextManagerMixin")

MARKDOWN = re.compile(
    r"""
    (?P<code> ^[ ]*```[\s\S]*?^[ ]*``` | `[^`\n]+` )
    | (?P<before> \]\( | \]:[ ]+ ) (?P<path> [^)\s:\#]+\.md ) (?P<anchor> (?:\#[\w-]+)? )
    | \[ `? (?P<name> [^\]`]+ ) `? \] \[ (?P<target> [\w.]* ) \]
    """,
    re.VERBOSE | re.MULTILINE,
)

# Where each exported name is documented: ("httpx2", "WebSocketSession") -> "httpx2.websockets".
public: dict[tuple[str, str], str] = {}
problems: list[str] = []


def page_name(path: Path) -> str:
    """The module name under which a Markdown file is rendered. It also decides the URL."""
    if path == ROOT / "docs/index.md":
        return "index"
    if path == ROOT / "src/httpcore2/docs/index.md":
        return "httpcore2"
    if path.is_relative_to(ROOT / "src/httpcore2/docs"):
        return ".".join(("guide.httpcore2", *path.relative_to(ROOT / "src/httpcore2/docs").with_suffix("").parts))
    if path.is_relative_to(ROOT / "docs"):
        return ".".join(("guide", *path.relative_to(ROOT / "docs").with_suffix("").parts))
    return f"guide.{path.stem.lower()}"


def convert(text: str, folder: Path, page: str, pages: dict[Path, str]) -> str:
    """Point links to Markdown files at their pages, and turn `[name][target]` references into code."""

    def replace(match: re.Match[str]) -> str:
        if match["path"]:
            target = (folder / match["path"]).resolve()
            if target not in pages:
                problems.append(f"{page}: link to {match['path']}, which is not in the menu")
                return match[0]
            return f"{match['before']}{relative_link(page, pages[target])}{match['anchor']}"
        if match["name"] and f"[{match['target']}]: " not in text:
            return f"`{match['name']}`"
        return match[0]

    return MARKDOWN.sub(replace, text)


def restore_modules(package: str) -> None:
    """
    Undo what hides the source from pdoc.

    Both packages set `__module__` on their exports, so pdoc looks for the source in `__init__.py`. On Python 3.13+,
    setting it also deletes `__firstlineno__`. The type aliases become named ones, so signatures show their names.
    """
    aliases_module = sys.modules[f"{package}._types"]
    alias_names = re.findall(
        r"^([A-Z]\w+) = (?!TypeVar)", Path(aliases_module.__file__).read_text("utf8"), re.MULTILINE
    )
    aliases = {name: typing.TypeAliasType(name, getattr(aliases_module, name)) for name in alias_names}
    for name, module in list(sys.modules.items()):
        if name.partition(".")[0] != package:
            continue
        vars(module).update({alias: value for alias, value in aliases.items() if alias in vars(module)})
        if name == package:
            continue
        for node in ast.parse(Path(module.__file__).read_text("utf8")).body:
            obj = getattr(module, getattr(node, "name", ""), None)
            if getattr(obj, "__module__", None) == package:
                obj.__module__ = name
                if isinstance(node, ast.ClassDef):
                    obj.__firstlineno__ = (node.decorator_list or [node])[0].lineno


def public_module(module: str, name: str) -> str | None:
    """The module that documents a class or function, given the module that defines it."""
    return public.get((module.partition(".")[0], name))


def prepare(namespace: pdoc.doc.Namespace, pages: dict[Path, str]) -> None:
    """
    Convert the docstrings, and hide private base classes.

    Members inherited from a private base class become members of the class itself. For public base classes, the
    private module is replaced by the public one, so that pdoc links to them.
    """
    namespace.docstring = convert(namespace.docstring, API[namespace.modulename], namespace.modulename, pages)
    for member in namespace.members.values():
        module, name = member.taken_from
        if isinstance(namespace, pdoc.doc.Class) and module.partition(".")[0] in PACKAGES:
            owner = public_module(module, name.rpartition(".")[0])
            member.taken_from = (owner, name) if owner else (namespace.modulename, member.qualname)
        if isinstance(member, pdoc.doc.Class):
            bases = []
            for module, name, text in member.bases:
                if owner := public_module(module, name):
                    bases.append((owner, name, f"{owner}.{name}"))
                elif module.partition(".")[0] not in PACKAGES:
                    bases.append((module, name, text))
            member.bases = bases
            prepare(member, pages)
        else:
            member.docstring = convert(member.docstring, API[member.modulename], member.modulename, pages)


def public_names(text: str) -> str:
    """
    Replace private modules in an annotation: `httpx2._models.Response` becomes `httpx2.Response`.

    Python 3.15+ also writes the module that created a type alias, which is this script.
    """

    def replace(match: re.Match[str]) -> str:
        owner = public_module(match["module"], match["name"])
        return f"{owner}.{match['name']}" if owner else match[0]

    return re.sub(r"\b(?P<module>(?:httpx2|httpcore2)(?:\.\w+)*\._\w+)\.(?P<name>[A-Z]\w*)", replace, text).replace(
        "__main__.", ""
    )


class Page(HTMLParser):
    """Collects the anchors, links and visible text outside code of a rendered page."""

    def __init__(self, html: str) -> None:
        super().__init__()
        self.ids: set[str] = set()
        self.links: list[str] = []
        self.text = ""
        self.skipped: list[str] = []
        self.feed(html)

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        for name, value in attrs:
            if name == "id" and value:
                self.ids.add(value)
            elif name in ("href", "src") and value:
                self.links.append(value)
        if tag in ("code", "pre", "script", "style"):
            self.skipped.append(tag)

    def handle_endtag(self, tag: str) -> None:
        if self.skipped and self.skipped[-1] == tag:
            self.skipped.pop()

    def handle_data(self, data: str) -> None:
        if not self.skipped:
            self.text += data


def check(site: Path) -> Iterator[str]:
    """Look for broken links, anchors and images, and for markup that pdoc does not know."""
    pages = {path.relative_to(site).as_posix(): Page(path.read_text("utf8")) for path in site.rglob("*.html")}
    for name, page in pages.items():
        for link in page.links:
            if re.match(r"(https?|data|mailto):", link):
                continue
            path, _, anchor = link.partition("#")
            target = posixpath.normpath(posixpath.join(posixpath.dirname(name), path)) if path else name
            if not (site / target).is_file():
                yield f"{name}: broken link {link}"
            elif anchor and anchor not in pages[target].ids:
                yield f"{name}: no such anchor {link}"
        for line in page.text.splitlines():
            # `[name][target]`, `!!! note`, `::: module.name`, `_emphasis_`, and names from this script
            if re.search(r"\]\[|^\s*(!!!|:::) |(?<![\w./])_[^\W_][^_]*_(?!\w)|\b__main__\.", line):
                yield f"{name}: leftover markup {line.strip()!r}"


def build() -> None:
    menu = [ROOT / entry for entries in MENU.values() for entry in entries if entry.endswith(".md")]
    guides = [*(ROOT / "docs").rglob("*.md"), *(ROOT / "src/httpcore2/docs").rglob("*.md")]
    problems.extend(f"{path.relative_to(ROOT)}: not in the menu" for path in sorted({*guides} - {*menu}))
    pages = {path: page_name(path) for path in menu}

    for name in API:
        importlib.import_module(name)
    for package in PACKAGES:
        restore_modules(package)
    type(sys.modules["httpx2"].USE_CLIENT_DEFAULT).__repr__ = lambda self: "USE_CLIENT_DEFAULT"

    api = {name: pdoc.doc.Module.from_name(name) for name in API}
    for name, module in api.items():
        public.update({(name.partition(".")[0], export): name for export in module.obj.__all__})
    for module in api.values():
        prepare(module, pages)
    format_annotation = pdoc.doc._remove_collections_abc  # pdoc passes every annotation through this function
    pdoc.doc._remove_collections_abc = lambda text: public_names(format_annotation(text))

    documents = dict(api)
    for path, name in pages.items():
        text = convert(path.read_text("utf8"), path.parent, name, pages)
        if name in api:
            api[name].docstring = text
        else:
            documents[name] = pdoc.doc.Module(types.ModuleType(name, text))
    titles = {}
    for name, module in documents.items():
        heading = re.match(r"# (.+)", module.docstring)
        titles[name] = heading[1] if heading else name
        if name not in api:
            module.fullname = titles[name]  # shown in the search results

    # Page, label and anchor of each menu entry. The introduction to `httpcore2` shares its page with the API.
    menu_entries = {
        group: [
            (pages[ROOT / entry], titles[pages[ROOT / entry]], "")
            if entry.endswith(".md")
            else (entry, entry, "" if titles[entry] == entry else "#api")
            for entry in entries
        ]
        for group, entries in MENU.items()
    }

    # "mixed" adds a broken entry to the contents list for each heading that contains code or a link.
    markdown_extensions["header-ids"]["mixed"] = False
    pdoc.render.configure(
        docformat="google",
        footer_text=f"httpx2 {sys.modules['httpx2'].__version__}",
        show_source=False,
        template_directory=ROOT / "docs/templates",
    )
    pdoc.render.env.globals.update(titles=titles, relative_link=relative_link, menu=menu_entries)
    # A search result can appear on any page, where relative links and images would not work.
    to_html = pdoc.search.to_html
    pdoc.search.to_html = lambda text: re.sub(r"</?a\b[^>]*>|<img\b[^>]*>", "", to_html(text))

    shutil.rmtree(SITE, ignore_errors=True)
    for name, module in documents.items():
        path = SITE / f"{name.replace('.', '/')}.html"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(pdoc.render.html_module(module, api), "utf8")
    (SITE / "search.js").write_text(pdoc.render.search_index(documents), "utf8")
    shutil.copytree(ROOT / "docs/img", SITE / "guide/img")
    problems.extend(check(SITE))


if __name__ == "__main__":
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        build()
    problems.extend(f"warning: {w.message}" for w in caught if not EXPECTED_WARNINGS.search(str(w.message)))
    if problems:
        sys.exit("\n".join(problems))
    print(f"Built {len(list(SITE.rglob('*.html')))} pages in {SITE}")
