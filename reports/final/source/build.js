// Minimal markdown -> docx converter for the CS486 report.
// Supports: "# " H1 (title), "## " section, "### " subsection, paragraphs with **bold**/*italic*,
// "- " bullets, "![Figure N. caption](path|widthInches)", pipe tables preceded by a "Table N. ..." line,
// "::pagebreak", "::center text", "::ref [n] text" (hanging indent references).
const fs = require('fs');
const path = require('path');
const d = require('docx');
const { Document, Packer, Paragraph, TextRun, HeadingLevel, AlignmentType, Table, TableRow, TableCell,
  WidthType, ShadingType, ImageRun, PageBreak, LevelFormat, Footer, PageNumber, BorderStyle, ExternalHyperlink } = d;

const [, , src, out] = process.argv;
const md = fs.readFileSync(src, 'utf8').split('\n');
const FONT = 'Times New Roman';
const BODY = 24; // half-points = 12pt
const TEXTW = 9360; // 6.5in

function runs(text, base = {}) {
  const out = [];
  const re = /(\*\*[^*]+\*\*|\*[^*]+\*|https?:\/\/[^\s)]+[^\s).,;])/g;
  let last = 0, m;
  while ((m = re.exec(text))) {
    if (m.index > last) out.push(new TextRun({ text: text.slice(last, m.index), ...base }));
    const t = m[0];
    if (t.startsWith('**')) out.push(new TextRun({ text: t.slice(2, -2), bold: true, ...base }));
    else if (t.startsWith('*')) out.push(new TextRun({ text: t.slice(1, -1), italics: true, ...base }));
    else out.push(new ExternalHyperlink({ link: t, children: [new TextRun({ text: t, style: 'Hyperlink', ...base })] }));
    last = m.index + t.length;
  }
  if (last < text.length) out.push(new TextRun({ text: text.slice(last), ...base }));
  return out;
}

const children = [];
let i = 0;
let para = [];
function flush() {
  if (!para.length) return;
  children.push(new Paragraph({ children: runs(para.join(' ')), alignment: AlignmentType.JUSTIFIED, spacing: { after: 120, line: 264 } }));
  para = [];
}
function cell(text, header, w) {
  return new TableCell({
    width: { size: w, type: WidthType.DXA },
    shading: header ? { type: ShadingType.CLEAR, color: 'auto', fill: 'E7E6E6' } : undefined,
    margins: { top: 40, bottom: 40, left: 80, right: 80 },
    children: [new Paragraph({ children: runs(text.trim(), { size: 20, bold: header || undefined }), spacing: { after: 0 } })],
  });
}
while (i < md.length) {
  const line = md[i];
  if (line.startsWith('<!--')) { while (!md[i].includes('-->')) i++; i++; continue; }
  if (!line.trim()) { flush(); i++; continue; }
  if (line.startsWith('# ')) { flush(); children.push(new Paragraph({ heading: HeadingLevel.TITLE, alignment: AlignmentType.CENTER, children: runs(line.slice(2)) })); i++; continue; }
  if (line.startsWith('## ')) { flush(); children.push(new Paragraph({ heading: HeadingLevel.HEADING_1, children: runs(line.slice(3)) })); i++; continue; }
  if (line.startsWith('### ')) { flush(); children.push(new Paragraph({ heading: HeadingLevel.HEADING_2, children: runs(line.slice(4)) })); i++; continue; }
  if (line.startsWith('::pagebreak')) { flush(); children.push(new Paragraph({ children: [new PageBreak()] })); i++; continue; }
  if (line.startsWith('::center ')) { flush(); children.push(new Paragraph({ alignment: AlignmentType.CENTER, spacing: { after: 60 }, children: runs(line.slice(9)) })); i++; continue; }
  if (line.startsWith('::ref ')) { flush(); children.push(new Paragraph({ indent: { left: 540, hanging: 540 }, spacing: { after: 80 }, children: runs(line.slice(6), { size: 22 }) })); i++; continue; }
  if (line.startsWith('- ')) { flush(); children.push(new Paragraph({ numbering: { reference: 'bul', level: 0 }, spacing: { after: 60 }, children: runs(line.slice(2)) })); i++; continue; }
  const fig = line.match(/^!\[(.+)\]\((.+?)\|([\d.]+)\)$/);
  if (fig) {
    flush();
    const p = path.resolve(path.dirname(src), fig[2]);
    const buf = fs.readFileSync(p);
    const w = buf.readUInt32BE(16), h = buf.readUInt32BE(20); // PNG IHDR
    const wi = parseFloat(fig[3]) * 96;
    children.push(new Paragraph({ alignment: AlignmentType.CENTER, keepNext: true, spacing: { before: 120, after: 60 }, children: [new ImageRun({ type: 'png', data: buf, transformation: { width: wi, height: wi * h / w }, altText: { title: fig[1], description: fig[1], name: path.basename(p) } })] }));
    children.push(new Paragraph({ alignment: AlignmentType.CENTER, spacing: { after: 200 }, children: runs(fig[1], { size: 22 }) }));
    i++; continue;
  }
  if (/^Table \d+\./.test(line) && md[i + 1] && md[i + 1].startsWith('|')) {
    flush();
    children.push(new Paragraph({ alignment: AlignmentType.CENTER, keepNext: true, spacing: { before: 120, after: 60 }, children: runs(line, { size: 22 }) }));
    i++;
    const rows = [];
    while (i < md.length && md[i].startsWith('|')) { rows.push(md[i]); i++; }
    const parsed = rows.filter(r => !/^\|[\s:|-]+\|$/.test(r)).map(r => r.slice(1, -1).split('|'));
    const ncol = parsed[0].length;
    // column widths from max text length
    const len = Array.from({ length: ncol }, (_, c) => Math.max(...parsed.map(r => Math.min((r[c] || '').trim().length, 60))) + 4);
    const tot = len.reduce((a, b) => a + b, 0);
    const widths = len.map(l => Math.floor(TEXTW * l / tot));
    widths[ncol - 1] += TEXTW - widths.reduce((a, b) => a + b, 0);
    children.push(new Table({ width: { size: TEXTW, type: WidthType.DXA }, columnWidths: widths,
      rows: parsed.map((r, ri) => new TableRow({ tableHeader: ri === 0, children: r.map((c, ci) => cell(c, ri === 0, widths[ci])) })) }));
    children.push(new Paragraph({ spacing: { after: 120 }, children: [] }));
    continue;
  }
  para.push(line.trim()); i++;
}
flush();

const doc = new Document({
  creator: 'Pranaya Bista K. Shahi',
  title: 'CS486 Final Report',
  styles: {
    default: { document: { run: { font: FONT, size: BODY } } },
    paragraphStyles: [
      { id: 'Title', name: 'Title', basedOn: 'Normal', run: { font: FONT, size: 32, bold: true }, paragraph: { spacing: { before: 0, after: 160 }, keepNext: true } },
      { id: 'Heading1', name: 'Heading 1', basedOn: 'Normal', next: 'Normal', quickFormat: true, run: { font: FONT, size: 26, bold: true }, paragraph: { spacing: { before: 240, after: 100 }, keepNext: true, outlineLevel: 0 } },
      { id: 'Heading2', name: 'Heading 2', basedOn: 'Normal', next: 'Normal', quickFormat: true, run: { font: FONT, size: 24, bold: true, italics: true }, paragraph: { spacing: { before: 160, after: 80 }, keepNext: true, outlineLevel: 1 } },
    ],
  },
  numbering: { config: [{ reference: 'bul', levels: [{ level: 0, format: LevelFormat.BULLET, text: '•', alignment: AlignmentType.LEFT, style: { paragraph: { indent: { left: 540, hanging: 270 } } } }] }] },
  sections: [{
    properties: { page: { size: { width: 12240, height: 15840 }, margin: { top: 1440, bottom: 1440, left: 1440, right: 1440 } } },
    footers: { default: new Footer({ children: [new Paragraph({ alignment: AlignmentType.CENTER, children: [new TextRun({ children: [PageNumber.CURRENT], size: 20 })] })] }) },
    children,
  }],
});
Packer.toBuffer(doc).then(b => { fs.writeFileSync(out, b); console.log('wrote', out); });
