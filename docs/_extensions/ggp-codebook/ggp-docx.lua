-- GGP Word output (ggp-docx, ggp-codebook-docx).
-- Headings are numbered by their Word style (1, 1.1, 1.1.1), so `{.unnumbered}` headings get the style
-- "Heading Unnumbered" instead: still listed in the contents, without a number.
-- The title block sits on the teal cover, so the text starts on a new page.
local unnumbered = { [1] = "Heading Unnumbered", [2] = "Heading Unnumbered 2" }

function Header(h)
  if h.classes:includes("unnumbered") and unnumbered[h.level] then
    return pandoc.Div({ pandoc.Para(h.content) }, { ["custom-style"] = unnumbered[h.level] })
  end
end

function Pandoc(doc)
  if doc.meta.title then
    doc.blocks:insert(1, pandoc.RawBlock("openxml", '<w:p><w:r><w:br w:type="page"/></w:r></w:p>'))
  end
  return doc
end
