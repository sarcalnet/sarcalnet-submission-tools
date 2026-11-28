# SPDX-License-Identifier: MIT
#
# Copyright (c) 2025, the xcube team
#               2026, Antonio Valentino
#
# Permission is hereby granted, free of charge, to any person obtaining a
# copy of this software and associated documentation files (the "Software"),
# to deal in the Software without restriction, including without limitation
# the rights to use, copy, modify, merge, publish, distribute, sublicense,
# and/or sell copies of the Software, and to permit persons to whom the
# Software is furnished to do so, subject to the following conditions:
#
# The above copyright notice and this permission notice shall be included in
# all copies or substantial portions of the Software.
#
# THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
# IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
# FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
# AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
# LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
# FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER
# DEALINGS IN THE SOFTWARE.

# /// script
# dependencies = [
#   "openpyxl",
#   "argcomplete",
# ]
# requires-python = ">=3.11"
# ///

"""Generate documentation for the SARCalNet submission template.

The tool analyzes the SARCalNet submission template, extracts
the documentation for each of the fields, and generate
ReStructuredText documentation.

The input template file in XLSX format is assumed to have:
* display title in row 1,
* field name in row 2,
* indication of mandatory/optional fields in row 3,
* literal comment blocks in rows 4-5.

"""

import re
import abc
import types
import shutil
import pathlib
import argparse
import textwrap
import functools
from typing import NamedTuple
from collections.abc import Mapping, Iterator, Collection

import openpyxl


class OldFieldInfoRows(NamedTuple):
    title: int = 1
    field_id: int = 2
    mandatory: int = 3
    description: int = 4
    validity_range: int = 5
    # units: int = 1


class FieldInfoRows(NamedTuple):
    title: int = 1
    field_id: int = 2
    mandatory: int = 3
    units: int = 4
    description: int = 5
    validity_range: int = 6


class FieldInfo(NamedTuple):
    title: str
    field_id: str
    mandatory: str
    description: str
    units: str = ""
    validity_range: str = ""


class ChangeRecord(NamedTuple):
    date: str
    version: str
    description: str


MAX_LINE_LEN = 80
DEFAULT_SKIP_SHEETS = frozenset(
    {
        "README",
        "definitions",
    }
)
DEFAULT_INFO_ROWS = FieldInfoRows()
SHEETS_NAME_TO_TITLE: dict[str, str] = {
    "README": "README",
    "site": "Calibration Sites",
    "cr": "Corner Reflectors",
    "survey": "Calibration Site Surveys",
    "unavailability (optional)": "Site unavailability",
    "definitions": "Definitions",
}
DEFAULT_CHANGELOG_SHEET = "README"


class DataModel:
    def __init__(
        self,
        filename,
        skip_sheet: Collection[str] = DEFAULT_SKIP_SHEETS,
        field_info_rows: FieldInfoRows = DEFAULT_INFO_ROWS,
        changelog_sheet: str = DEFAULT_CHANGELOG_SHEET,
    ):
        self._wb = openpyxl.load_workbook(
            filename,
            read_only=True,
            data_only=False,
        )
        self._skip_sheets = {sheet.casefold() for sheet in skip_sheet}
        self._field_info_rows = FieldInfoRows(*field_info_rows)
        self._changelog_sheet = changelog_sheet

    def iter_sections(self) -> Iterator[str]:
        for title in self._wb.sheetnames:
            if title.casefold() not in self._skip_sheets:
                yield title

    @functools.cache  # noqa: B019
    def _used_columns(self, section: str, rows: FieldInfoRows) -> list[int]:
        # TODO: why not just "range(1, self._wb[section].max_column + 1)" ?
        ws = self._wb[section]
        columns = []
        for col in range(1, ws.max_column + 1):
            values = [ws.cell(row=row, column=col).value for row in rows]
            if any(value is not None for value in values):
                columns.append(col)
        return columns

    @staticmethod
    def _cell_text(value):
        return "" if value is None else str(value).strip()

    def iter_fields(
        self,
        section: str,
        info: FieldInfoRows | None = None,
    ) -> Iterator[FieldInfo]:
        info_rows: FieldInfoRows = (
            info if info is not None else self._field_info_rows
        )

        ws = self._wb[section]
        for col in self._used_columns(section, info_rows):
            yield FieldInfo(
                title=self._cell_text(
                    ws.cell(row=info_rows.title, column=col).value
                ),
                field_id=self._cell_text(
                    ws.cell(row=info_rows.field_id, column=col).value
                ),
                mandatory=self._cell_text(
                    ws.cell(row=info_rows.mandatory, column=col).value
                ),
                description=self._cell_text(
                    ws.cell(row=info_rows.description, column=col).value
                ),
                units=self._cell_text(
                    ws.cell(row=info_rows.units, column=col).value
                ),
                validity_range=self._cell_text(
                    ws.cell(row=info_rows.validity_range, column=col).value
                ),
            )

    def get_changelog(self) -> list[ChangeRecord]:
        sheet = self._wb[self._changelog_sheet]
        return [
            ChangeRecord(
                date=(
                    date.value.date().isoformat()
                    if date.is_date
                    else date.value
                ),
                version=version.value or "",
                description=description.value or "",
            )
            for date, version, description, *_ in sheet.iter_rows()
            if date.value is not None
        ]


class BaseFormatter:
    _title_spec: Mapping[int, tuple[str, bool]] = types.MappingProxyType(
        {
            1: ("#", True),
            2: ("*", True),
            3: ("=", False),
            4: ("-", False),
            5: ("^", False),
            6: ('"', False),
        }
    )

    @classmethod
    def make_title(cls, title: str, level: int) -> str:
        """Return lines of a RST formatted title of the specified level."""
        char, overline = cls._title_spec[level]
        underline_str = f"{char * len(title)}"
        lines = [underline_str] if overline else []
        lines.extend([title, f"{char * len(title)}"])
        return "\n".join(lines)

    @staticmethod
    def literal_block(text, indent: int | str = 4) -> str:
        """Generate lines of a RST literal block."""
        prefix = indent if isinstance(indent, str) else " " * indent
        lines = []
        lines.append("::")
        lines.append("")
        lines.extend(textwrap.indent(text, prefix=prefix).splitlines())
        return "\n".join(lines)

    @staticmethod
    def field_block(label: str, value, indent: str | int = 4) -> str:
        prefix = " " * indent if isinstance(indent, int) else indent
        lines = [f":{label}:"]
        # if any(len(line) >= MAX_LINE_LEN for line in value.splitlines()):
        #     lines.extend(
        #         textwrap.wrap(
        #             value,
        #             MAX_LINE_LEN,
        #             initial_indent=prefix,
        #             subsequent_indent=prefix,
        #         )
        #     )
        # else:
        #     lines.append(textwrap.indent(value, prefix=prefix))
        lines.append(textwrap.indent(value, prefix=prefix))
        return "\n".join(lines)

    @staticmethod
    def _is_rst_listing(paragraph) -> bool:
        paragraph = textwrap.dedent(paragraph)
        return all(line[0] == "-" for line in paragraph.splitlines())

    @staticmethod
    def _is_rst_code(paragraph: str) -> bool:
        return paragraph != textwrap.dedent(paragraph)

    @classmethod
    def _format_paragraph(cls, description: str) -> str:
            parts = []
            for paragraph in re.split(
                r"\n\W*\n", description, flags=re.MULTILINE
            ):
                if (
                    not cls._is_rst_listing(paragraph)
                    and not cls._is_rst_code(paragraph)
                ):
                    parts.append(
                        "\n".join(textwrap.wrap(paragraph, MAX_LINE_LEN))
                    )
                else:
                    parts.append(paragraph)
            return "\n\n".join(parts)

    @abc.abstractmethod
    def format_section(
        self, title: str, fields: Iterator[FieldInfo], level: int = 1
    ) -> str:
        """Generate lines of a RST section."""

    @classmethod
    def format_changelog(
        cls,
        changelog: list[ChangeRecord],
        title: str = "Change History",
        level: int = 1,
    ) -> str:
        parts = []
        parts.append(cls.make_title(title, level=level))

        for record in reversed(changelog):
            section_title = f"{record.version} ({record.date or 'UNRELEASED'})"
            parts.append(cls.make_title(section_title, level=level + 1))

            changelist = "\n".join(
                "\n".join(
                    textwrap.wrap(
                        item,
                        initial_indent="- ",
                        subsequent_indent="  ",
                        width=MAX_LINE_LEN,
                    )
                )
                for item in record.description.splitlines()
            )
            parts.append(changelist)

        return "\n\n".join(parts)


class SimpleFormatter(BaseFormatter):
    def format_description(self, description: str, level: int = 3) -> str:
        parts = []
        parts.append(self.make_title("Description", level))
        parts.append("")
        parts.append(self._format_paragraph(description))
        return "\n\n".join(parts)

    def format_validity_range(self, validity_range: str, level: int = 3) -> str:
        parts = []
        parts.append(self.make_title("Constraints", level))
        parts.append("")
        parts.append(self.literal_block(validity_range))
        return "\n".join(parts)

    def format_field(self, field_info: FieldInfo, level: int = 2) -> str:
        parts = []

        column_title = field_info.title or field_info.field_id
        parts.append(self.make_title(column_title, level))
        parts.append("")
        parts.append(self.field_block("Field name", field_info.field_id))
        parts.append(self.field_block("Required", field_info.mandatory))
        parts.append("")

        if field_info.description:
            parts.append("")
            parts.append(
                self.format_description(field_info.description, level + 1)
            )
            parts.append("")

        if field_info.validity_range:
            parts.append("")
            parts.append(
                self.format_validity_range(field_info.validity_range, level + 1)
            )
            parts.append("")

        return "\n".join(parts)

    def format_section(
        self, title: str, fields: Iterator[FieldInfo], level: int = 1
    ) -> str:
        """Generate lines of a RST section."""
        parts = []

        title = SHEETS_NAME_TO_TITLE[title]
        parts.append(self.make_title(title, level))
        parts.append("")

        for field_info in fields:
            parts.append(self.format_field(field_info, level=level + 1))
            parts.append("")

        return "\n".join(parts)


class CompactFormatter(BaseFormatter):
    def format_description(self, description: str) -> str:
        return self._format_paragraph(description)

    def format_field(self, field_info: FieldInfo, level: int = 2) -> str:
        parts = []

        column_title = field_info.title or field_info.field_id
        parts.append(self.make_title(column_title, level))
        parts.append("")
        if field_info.description:
            parts.append(self.format_description(field_info.description))
            parts.append("")
        parts.append(self.field_block("Field ID", f"``{field_info.field_id}``"))
        parts.append(self.field_block("Units", field_info.units or "--"))
        parts.append(self.field_block("Required", field_info.mandatory))
        parts.append(
            self.field_block(
                "Validity range", field_info.validity_range or "--"
            )
        )
        parts.append("")

        return "\n".join(parts)

    def format_section(
        self, title: str, fields: Iterator[FieldInfo], level: int = 1
    ) -> str:
        """Generate lines of a RST section."""
        parts = []

        title = SHEETS_NAME_TO_TITLE[title]
        parts.append(self.make_title(title, level))
        parts.append("")

        for field_info in fields:
            parts.append(self.format_field(field_info, level=level + 1))
            parts.append("")

        parts.pop()  # drop tha last empty line

        return "\n".join(parts)


class BaseDocGenerator(abc.ABC):
    def __init__(
        self,
        model: DataModel,
        title: str,
        *,
        preamble: str | None = None,
        formatter: BaseFormatter | None = None,
    ):
        self.model = model
        self.title = title
        self.preamble = preamble
        self.formatter = (
            formatter if formatter is not None else SimpleFormatter()
        )

    @abc.abstractmethod
    def generate_doc(self, out_path: pathlib.Path, force: bool = False) -> None:
        """Generate the entire document."""


def _remove(path: pathlib.Path, force: bool = False) -> None:
    if path.exists():
        if force:
            if path.is_dir():
                shutil.rmtree(path)
            else:
                path.unlink()
        else:
            raise FileExistsError(path)


class SingleFileDocGenerator(BaseDocGenerator):
    def format_doc(self) -> str:
        parts = []
        parts.append(self.formatter.make_title(self.title, 1))
        parts.append("")
        if self.preamble:
            parts.append(self.preamble)
            parts.append("")

        for section in self.model.iter_sections():
            parts.append("")
            section_str = self.formatter.format_section(
                section, fields=self.model.iter_fields(section), level=2
            )
            parts.append(section_str)

        return "\n".join(parts)

    def generate_doc(self, out_path: pathlib.Path, force: bool = False) -> None:
        """Generate the RST document."""
        _remove(out_path, force)
        out_path.write_text(self.format_doc())


class SphinxDocGenerator(BaseDocGenerator):
    @staticmethod
    def _normalize_filename(name: str) -> str:
        name = re.sub(r"\s*\(.*\)\s*", "", name)
        return name.lower().replace(" ", "_")

    def format_toctree(
        self, items: Iterator[str], indent: str | int = 3
    ) -> str:
        prefix = " " * indent if isinstance(indent, int) else indent
        lines = []
        lines.append(".. toctree::")
        # lines.append("   :maxdepth: 2")
        lines.append("")
        lines.extend(f"{prefix}{item}" for item in items)
        lines.append("")
        return "\n".join(lines)

    def format_index(self, items: Iterator[str]) -> str:
        parts = []
        parts.append(self.formatter.make_title(self.title, level=1))
        parts.append("")
        if self.preamble:
            parts.append(self.preamble)
            parts.append("")
        parts.append(self.format_toctree(items))
        return "\n".join(parts)

    def format_doc(self, section: str) -> str:
        return self.formatter.format_section(
            section, fields=self.model.iter_fields(section), level=1
        )

    def generate_doc(self, out_path: pathlib.Path, force: bool = False) -> None:
        """Generate the document.

        Output is stored on RST file per section plus a sphinx index.rst file.
        """
        out_path.mkdir(parents=True, exist_ok=True)

        toc_entries = []
        for section in self.model.iter_sections():
            section_text = self.format_doc(section)
            section_name = self._normalize_filename(
                SHEETS_NAME_TO_TITLE.get(section, section)
            )
            section_path = out_path / f"{section_name}.rst"
            _remove(section_path, force)
            section_path.write_text(section_text)
            toc_entries.append(section_name)

        changelog = self.formatter.format_changelog(self.model.get_changelog())
        section_name = "changelog"
        section_path = out_path / f"{section_name}.rst"
        _remove(section_path, force)
        section_path.write_text(changelog)
        toc_entries.append(section_name)

        index_path = out_path / "index.rst"
        _remove(index_path, force)
        index_path.write_text(self.format_index(toc_entries))


def title_from_source(source: pathlib.Path):
    stem = source.stem
    stem = re.sub(r"_v\d+(?:\.\d+)*$", "", stem)
    stem = stem.replace("_submission_template", " Submission Template")
    words = stem.replace("_", " ").replace("-", " ").split()
    return " ".join(
        "SARCalNet" if word.lower() == "sarcalnet" else word.title()
        for word in words
    )


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=pathlib.Path, help="Input XSLX file.")
    parser.add_argument(
        "--output",
        type=pathlib.Path,
        help=(
            "Output path. Defaults to '<source-stem>.rst' for 'single-file' "
            "generator and to <source-stem> for 'sphinx' generator."
        ),
    )
    parser.add_argument(
        "--title",
        help=(
            "Document title. Defaults to a readable title from the source "
            "file name."
        ),
    )
    parser.add_argument(
        "-g",
        "--generator",
        choices=("single-file", "sphinx"),
        default="single-file",
        help="Specify the documentation generator. Default: %(default)s.",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        default=False,
        help="Overwrite existing files or directories.",
    )
    parser.add_argument(
        "--skip-sheet",
        action="append",
        default=list(DEFAULT_SKIP_SHEETS),
        help="Sheet name to skip. Can be repeated. Defaults: %(default)s.",
    )
    parser.add_argument(
        "--title-row",
        type=int,
        default=DEFAULT_INFO_ROWS.title,
        help="Row containing human-readable column titles.",
    )
    parser.add_argument(
        "--field-id-row",
        type=int,
        default=DEFAULT_INFO_ROWS.field_id,
        help="Row containing field IDs.",
    )
    parser.add_argument(
        "--mandatory-row",
        type=int,
        default=DEFAULT_INFO_ROWS.mandatory,
        help="Row in which it is specified if a field is mandatory or not.",
    )
    parser.add_argument(
        "--units-row",
        type=int,
        default=DEFAULT_INFO_ROWS.units,
        help="Row containing the units specification.",
    )
    parser.add_argument(
        "--description-row",
        type=int,
        default=DEFAULT_INFO_ROWS.description,
        help="Row containing the description text.",
    )
    parser.add_argument(
        "--validity-range-row",
        type=int,
        default=DEFAULT_INFO_ROWS.validity_range,
        help="Row containing the definition of validity ranges.",
    )
    try:
        import argcomplete

        argcomplete.autocomplete(parser)
    except ImportError:
        pass
    return parser.parse_args()


def main():
    args = parse_args()
    source = args.source
    if args.generator == "sphinx":
        generator_type = SphinxDocGenerator
        output = args.output or pathlib.Path(source.stem)
    else:
        generator_type = SingleFileDocGenerator
        output = args.output or pathlib.Path(f"{source.stem}.rst")

    doc_title = args.title or title_from_source(source)
    skip_sheets = {sheet.casefold() for sheet in args.skip_sheet}
    field_info_rows = FieldInfoRows(
        title=args.title_row,
        field_id=args.field_id_row,
        mandatory=args.mandatory_row,
        description=args.description_row,
        units=args.units_row,
        validity_range=args.validity_range_row,
    )

    model = DataModel(
        source, skip_sheet=skip_sheets, field_info_rows=field_info_rows
    )

    preamble = f"Source file: ``{source.name}``"
    generator = generator_type(
        model, doc_title, preamble=preamble, formatter=CompactFormatter()
    )
    generator.generate_doc(output, force=args.force)


if __name__ == "__main__":
    main()
