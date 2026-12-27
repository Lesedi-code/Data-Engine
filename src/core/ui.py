from __future__ import annotations

import pyarrow as pa
from rich import box
from rich.console import Console
from rich.panel import Panel
from rich.table import Table
from rich.theme import Theme

try:
    import questionary
except ImportError:  # pragma: no cover
    questionary = None

MACOS_DARK_THEME = Theme(
    {
        "info": "#0A84FF",
        "accent": "#0A84FF",
        "success": "#48A878",
        "warning": "#B68232",
        "danger": "#D9534F",
        "muted": "#8E8E93",
        "text": "#F5F5F7",
        "table.header": "bold #F5F5F7",
    }
)

console = Console(theme=MACOS_DARK_THEME)

MACOS_PROMPT_STYLE = (
    questionary.Style(
        [
            ("qmark", "fg:#0A84FF bold"),
            ("question", "fg:#F5F5F7 bold"),
            ("answer", "fg:#48A878"),
            ("pointer", "fg:#0A84FF bold"),
            ("highlighted", "fg:#F5F5F7 bg:#1C2530 bold"),
            ("selected", "fg:#48A878"),
            ("separator", "fg:#3A3A3C"),
            ("instruction", "fg:#8E8E93"),
            ("text", "fg:#F5F5F7"),
            ("disabled", "fg:#636366"),
        ]
    )
    if questionary is not None
    else None
)

_NUMERIC_TYPES = (
    pa.types.is_integer,
    pa.types.is_floating,
    pa.types.is_decimal,
)

_BORDER_STYLE_MAP = {
    "yellow": "info",
    "green": "info",
    "bright_green": "accent",
    "cyan": "info",
    "red": "danger",
}


def _is_numeric_arrow_type(dtype: pa.DataType) -> bool:
    return any(fn(dtype) for fn in _NUMERIC_TYPES)


def render_gate_panel(
    title: str,
    rows: list[tuple[str, str, str | None]],
    *,
    border_style: str = "info",
) -> None:
    """Render a macOS-styled key/value gate panel with unified theme tokens."""
    grid = Table.grid(padding=(0, 2))
    grid.add_column(style="accent", no_wrap=True)
    grid.add_column(style="text", overflow="fold")

    for label, value, value_style in rows:
        rendered_val = f"[{value_style}]{value}[/{value_style}]" if value_style else value
        grid.add_row(label, rendered_val)

    clean_title = " ".join(str(title).splitlines()).strip()
    mapped_border = _BORDER_STYLE_MAP.get(border_style, border_style)
    console.print(
        Panel(
            grid,
            title=clean_title,
            border_style=mapped_border,
            padding=(0, 1),
            expand=False,
        ),
        highlight=False,
    )

def render_arrow_table(
    arrow_table: pa.Table,
    *,
    title: str,
    total_rows: int | None = None,
    max_rows: int = 15,
    max_col_width: int = 32,
    single_line: bool = True,
) -> None:
    """Render an Arrow table as a clean macOS-style Rich table (columns & rows)."""
    table = Table(
        title=title,
        title_style="bold #F5F5F7",
        box=box.SIMPLE_HEAD,
        border_style="#3A3A3C",
        header_style="bold #0A84FF",
        row_styles=["", "on #14171C"],
        pad_edge=False,
        expand=False,
    )

    col_names = list(arrow_table.column_names)
    numeric_flags = [
        _is_numeric_arrow_type(arrow_table.schema.field(i).type)
        for i in range(len(col_names))
    ]

    for name, is_num in zip(col_names, numeric_flags):
        table.add_column(
            name,
            justify="right" if is_num else "left",
            min_width=len(name),
            max_width=max_col_width,
            overflow="ellipsis",
            no_wrap=True if is_num else single_line,
        )

    limit = min(max_rows, arrow_table.num_rows)
    columns = [
        arrow_table.column(i).slice(0, limit).to_pylist()
        for i in range(len(col_names))
    ]

    for row_idx in range(limit):
        cells = []
        for col_idx in range(len(col_names)):
            val = columns[col_idx][row_idx]
            if val is None:
                cells.append("[#636366]NULL[/#636366]")
            else:
                text_val = str(val).replace("\n", " ")
                cells.append(text_val)
        table.add_row(*cells)

    console.print()
    console.print(table)

    shown = limit
    total = total_rows if total_rows is not None else arrow_table.num_rows
    if total > shown:
        console.print(f"[muted]Showing {shown:,} of {total:,} rows[/muted]\n")
    else:
        console.print(f"[muted]{total:,} rows[/muted]\n")
