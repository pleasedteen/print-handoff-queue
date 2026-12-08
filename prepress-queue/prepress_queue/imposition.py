"""纯标准库的模拟拼版转换。

真实印前流程会调用 RIP/拼版软件；这里把作业清单转换成一份可被阅读器识别的
最小 PDF，内容包含拼版版面、页格、裁切标记和作业元数据。同一个字节产物会被
所有选中的接收端领取，因此各端保存的文件 SHA-256 完全一致。
"""

from __future__ import annotations

import hashlib
import time
from typing import Any, Mapping

PDF_PAGE_WIDTH = 842.0  # A4 横向，单位 point
PDF_PAGE_HEIGHT = 595.0


def _pdf_text(value: Any) -> str:
    """把文本转成 PDF 字面量安全的 ASCII 字符串。"""
    text = str(value)
    text = text.replace("\\", "\\\\")
    text = text.replace("(", "\\(")
    text = text.replace(")", "\\)")
    # 标准 Helvetica 不保证包含中文；模拟产物统一使用 ASCII 标注。
    return text.encode("ascii", errors="replace").decode("ascii")


def _text(x: float, y: float, size: float, value: Any) -> bytes:
    return (
        f"BT /F1 {size:.2f} Tf {x:.2f} {y:.2f} Td "
        f"({_pdf_text(value)}) Tj ET\n"
    ).encode("ascii")


def _line(x1: float, y1: float, x2: float, y2: float, width: float = 0.6) -> bytes:
    return f"{width:.2f} w {x1:.2f} {y1:.2f} m {x2:.2f} {y2:.2f} l S\n".encode()


def _rect(x: float, y: float, w: float, h: float, width: float = 0.8) -> bytes:
    return f"{width:.2f} w {x:.2f} {y:.2f} re S\n".encode()


def build_sheet_stream(
    job_id: str,
    name: str,
    sheet_index: int,
    sheet_count: int,
    columns: int,
    rows: int,
    bleed_mm: float,
) -> bytes:
    margin = 34.0
    content = bytearray()

    # 页眉信息。
    content += b"0.15 w 0 0 0 RG\n"
    content += _text(42, PDF_PAGE_HEIGHT - 34, 17, f"PREPRESS IMPOSITION - SHEET {sheet_index + 1}/{sheet_count}")
    content += _text(
        42,
        PDF_PAGE_HEIGHT - 54,
        9.5,
        f"JOB={job_id} NAME={name} GRID={columns}x{rows} BLEED={bleed_mm:g}mm",
    )
    content += _line(42, PDF_PAGE_HEIGHT - 64, PDF_PAGE_WIDTH - 42, PDF_PAGE_HEIGHT - 64, 0.8)

    left = margin
    bottom = 46.0
    right = PDF_PAGE_WIDTH - margin
    top = PDF_PAGE_HEIGHT - 78.0
    width = right - left
    height = top - bottom
    panel_w = width / columns
    panel_h = height / rows

    # 外裁切框和每个拼版单元。
    content += b"0.55 w 0.25 0.25 0.25 RG\n"
    content += _rect(left, bottom, width, height, 1.0)

    for row in range(rows):
        for col in range(columns):
            x = left + col * panel_w
            y = bottom + row * panel_h
            panel_no = row * columns + col + 1
            content += _rect(x + 2, y + 2, panel_w - 4, panel_h - 4, 0.45)

            # 四角裁切/套准标记。
            mark = 7.0
            content += _line(x, y, x + mark, y, 0.5)
            content += _line(x, y, x, y + mark, 0.5)
            content += _line(x + panel_w, y, x + panel_w - mark, y, 0.5)
            content += _line(x + panel_w, y, x + panel_w, y + mark, 0.5)
            content += _line(x, y + panel_h, x + mark, y + panel_h, 0.5)
            content += _line(x, y + panel_h, x, y + panel_h - mark, 0.5)
            content += _line(x + panel_w, y + panel_h, x + panel_w - mark, y + panel_h, 0.5)
            content += _line(x + panel_w, y + panel_h, x + panel_w, y + panel_h - mark, 0.5)

            content += b"0 0 0 RG\n"
            content += _text(x + 9, y + panel_h - 19, 10, f"PANEL {panel_no:02d}")
            content += _text(x + 9, y + panel_h - 34, 7.5, f"SHEET {sheet_index + 1}")
            content += _text(x + 9, y + 10, 7.5, job_id)
            content += b"0.25 0.25 0.25 RG\n"

    # 页脚。
    content += b"0 0 0 RG\n"
    content += _text(42, 24, 8.5, "LOCAL SIMULATED PLATE OUTPUT - SAME ARTIFACT FOR ALL SELECTED RECEIVERS")
    return bytes(content)


def render_imposed_pdf(spec: Mapping[str, Any]) -> bytes:
    """根据作业清单生成确定性的模拟拼版 PDF。"""
    imposition = spec.get("imposition") if isinstance(spec.get("imposition"), Mapping) else {}
    job_id = str(spec.get("job_id", "UNKNOWN-JOB"))
    name = str(spec.get("name", job_id))
    sheet_count = max(1, int(imposition.get("sheets", 2) or 1))
    columns = max(1, int(imposition.get("columns", 2) or 1))
    rows = max(1, int(imposition.get("rows", 2) or 1))
    bleed_mm = float(imposition.get("bleed_mm", 3.0) or 0.0)

    objects: dict[int, bytes] = {}
    objects[1] = b"1 0 obj\n<< /Type /Catalog /Pages 2 0 R >>\nendobj\n"

    page_ids = [4 + 2 * i for i in range(sheet_count)]
    kids = " ".join(f"{pid} 0 R" for pid in page_ids)
    objects[2] = (
        b"2 0 obj\n<< /Type /Pages /Kids ["
        + kids.encode("ascii")
        + f"] /Count {sheet_count} >>\nendobj\n".encode("ascii")
    )
    objects[3] = b"3 0 obj\n<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>\nendobj\n"

    for i in range(sheet_count):
        page_id = 4 + 2 * i
        content_id = page_id + 1
        stream = build_sheet_stream(job_id, name, i, sheet_count, columns, rows, bleed_mm)
        objects[page_id] = (
            f"{page_id} 0 obj\n<< /Type /Page /Parent 2 0 R "
            f"/MediaBox [0 0 {PDF_PAGE_WIDTH:g} {PDF_PAGE_HEIGHT:g}] "
            f"/Resources << /Font << /F1 3 0 R >> >> "
            f"/Contents {content_id} 0 R >>\nendobj\n".encode("ascii")
        )
        objects[content_id] = (
            f"{content_id} 0 obj\n<< /Length {len(stream)} >>\nstream\n".encode("ascii")
            + stream
            + b"endstream\nendobj\n"
        )

    total_objects = 3 + 2 * sheet_count
    output = bytearray(b"%PDF-1.4\n%\xe2\xe3\xcf\xd3\n")
    offsets: list[int] = [0] * (total_objects + 1)
    for object_id in range(1, total_objects + 1):
        offsets[object_id] = len(output)
        output.extend(objects[object_id])

    xref_offset = len(output)
    output.extend(f"xref\n0 {total_objects + 1}\n".encode("ascii"))
    output.extend(b"0000000000 65535 f \n")
    for object_id in range(1, total_objects + 1):
        output.extend(f"{offsets[object_id]:010d} 00000 n \n".encode("ascii"))
    output.extend(
        f"trailer\n<< /Size {total_objects + 1} /Root 1 0 R >>\n"
        f"startxref\n{xref_offset}\n%%EOF\n".encode("ascii")
    )
    return bytes(output)


def simulate_conversion(spec: Mapping[str, Any]) -> bytes:
    """模拟拼版转换耗时并返回产物字节。"""
    delay = float(spec.get("conversion_seconds", 0.0) or 0.0)
    if delay > 0:
        time.sleep(min(delay, 10.0))
    return render_imposed_pdf(spec)


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()
