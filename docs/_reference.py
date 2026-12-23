"""Make reference/, a page per function and the lists of them, from the docstrings with quartodoc.

Run it before `quarto render docs`: reference.qmd includes the lists. _quarto.yml says which functions. The R package's
_reference.R writes pages of the same form from its help pages: change both together.
"""
import logging
import os
import re
from pathlib import Path

import yaml
from quartodoc import MdRenderer
from quartodoc.autosummary import BuilderPkgdown

logging.getLogger("griffe").setLevel(logging.ERROR)  # it warns that the code has no type annotations
os.chdir(Path(__file__).parent)
SOURCE = "https://github.com/jossl95/ggp_client/blob/HEAD/ggp_client/"
INHERIT = "ggpClient.download"  # the filters are documented there, and shown on the page of every method with them


def parts(doc):
    """The docstring by kind of section: text, parameters, returns, examples."""
    return {s.kind.value: s.value for s in doc.obj.docstring.parsed}


def arguments(doc):
    """{names: text}, where names may be several: "project, round"."""
    return {a.name: a.description for a in parts(doc).get("parameters", [])}


def called(doc):
    return f"{doc.name}()" if not doc.obj.is_attribute else doc.name


def linked(text, docs, path):
    """`download()` as a link to its page, except on that page itself. `read()` is found as read.read too."""
    def link(m):
        found = [p for p in docs if p == m[1]] or [p for p in docs if p.endswith("." + m[1])]
        return f"[{m[0]}]({found[0]}.qmd)" if found and found[0] != path else m[0]
    return re.sub(r"(?<!\[)`([\w.]+)\(\)`", link, text)


def summary(doc):
    return parts(doc)["text"].split("\n")[0].removesuffix(".")


class Renderer(MdRenderer):
    style = "ggp"

    def page(self, doc, path, docs):
        order = list(docs).index(path) + 1  # for previous and next
        p, own = parts(doc), arguments(doc)
        names = [] if doc.obj.is_attribute else [x.name for x in self._fetch_method_parameters(doc.obj)]
        for k, text in arguments(docs[INHERIT]).items():
            if set(k.split(", ")) <= set(names) - set(own):
                own[k] = text
        if (documented := {n for k in own for n in k.split(", ")}) != set(names):
            raise SystemExit(f"{doc.name}: arguments {names}, documented {sorted(documented)}")
        if missing := {"returns", "examples"} - set(p):
            raise SystemExit(f"{doc.name}: no {', '.join(missing)} in its docstring")
        file = Path(doc.obj.filepath).name
        usage = f"```python\n{doc.name}\n```" if doc.obj.is_attribute else self.signature(doc)
        out = [yaml.safe_dump({"title": called(doc), "subtitle": summary(doc), "order": order,
                               "repo-actions": False}, sort_keys=False)
               .join(["---\n", "---"]), f"Source: [`ggp_client/{file}`]({SOURCE}{file})", "## Usage", usage]
        if details := p["text"].partition("\n")[2].strip():
            out += ["## Details", details]
        if own:
            out.append("## Arguments")
            out += [f"`{k}`\n\n:   " + v.replace("\n", "\n    ") for k, v in own.items()]
        out += ["## Returns", "\n".join(r.description for r in p["returns"]),
                "## Examples", "```python\n" + "\n".join(text for _, text in p["examples"]) + "\n```"]
        return linked("\n\n".join(out) + "\n", docs, path)

    def summarize(self, layout):
        out = []
        for s in layout.sections:
            out += [f"## {s.title}", s.desc, "| Function | What it does |\n|:-----|:---------|\n" + "\n".join(
                f"| [`{called(p.contents[0])}`](reference/{p.path}.qmd) | {summary(p.contents[0])} |" for p in s.contents)]
        return "\n\n".join(out) + "\n"


class Builder(BuilderPkgdown):
    style = "ggp"
    out_inventory = "reference/objects.json"

    def write_index(self, blueprint):
        (Path(self.dir) / self.out_index).write_text(self.renderer.summarize(blueprint), encoding="utf-8")

    def write_doc_pages(self, pages, filter):
        docs = {p.path: p.contents[0] for p in pages}
        for path, doc in docs.items():
            (Path(self.dir) / f"{path}.qmd").write_text(self.renderer.page(doc, path, docs), encoding="utf-8")


config = yaml.safe_load(Path("_quarto.yml").read_text(encoding="utf-8"))["quartodoc"]
Path(config["dir"]).mkdir(exist_ok=True)
for old in Path(config["dir"]).glob("*.qmd"):  # a function that is gone
    old.unlink()
Builder(**config, renderer=Renderer(display_name="name")).build()
