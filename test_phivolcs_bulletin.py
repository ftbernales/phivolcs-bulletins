"""Offline regression tests for PHIVOLCS monthly bulletin parsing."""
import os
import tempfile
import unittest
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import phivolcs_bulletin as bulletin


def table(rows):
    return '<table class="MsoNormalTable">' + rows + '</table>'


def row(*values):
    return '<tr>' + ''.join(f'<td>{v}</td>' for v in values) + '</tr>'


HEADER = row('Date - Time', 'Latitude', 'Longitude', 'Depth', 'Mag', 'Location')
FIRST = row('<a href="one.html">01 Jun 2023 - 12:00 AM</a>',
            '08.88', '125.74', '006', '3.2', 'Sibagat')
SECOND = row('<a href="two.html">01 Jun 2023 - 12:01 AM</a>',
             '5.47', '124.84', '010', '2.3', 'Maasim')
PAGE = 'https://example.org/month/june.html'


@contextmanager
def output_directory():
    previous = Path.cwd()
    with tempfile.TemporaryDirectory() as tmp:
        try:
            os.chdir(tmp)
            Path('logs').mkdir()
            yield
        finally:
            os.chdir(previous)


class BulletinTests(unittest.TestCase):
    def read_page(self, html):
        response = SimpleNamespace(content=html.encode())
        with output_directory(), patch.object(bulletin, 'requests_retry', return_value=response), \
                patch.object(bulletin, '_get_event_info', return_value=None), \
                patch.object(bulletin, 'sleep'):
            return bulletin.get_page(PAGE)

    def test_larger_navigation_table_is_not_a_catalog(self):
        menu = table(row('2023', 'January', 'February', 'March', 'April', 'May') * 5)
        data = self.read_page(menu + table(HEADER + FIRST))
        self.assertEqual(data.location.tolist(), ['Sibagat'])
        self.assertEqual(data.lat.tolist(), [8.88])
        self.assertEqual(data.depth_km.tolist(), [6])
        self.assertEqual(data.datetime.iloc[0].isoformat(), '2023-05-31T16:00:00+00:00')

    def test_split_tables_keep_headerless_first_row_and_skip_repeated_headers(self):
        html = table(HEADER + FIRST) + table('') + table(SECOND + HEADER)
        data = self.read_page(html)
        self.assertEqual(data.location.tolist(), ['Sibagat', 'Maasim'])
        self.assertEqual(data.mag.tolist(), [3.2, 2.3])

    def test_missing_link_does_not_shift_event_details(self):
        unlinked = row('1 Jun 2023 - 12:00 AM', '8', '125', '10', '3', 'A')
        details = table(row('Info')) + table(
            row('Date', '1 Jun 2023 - 12:01:35 AM') + row('Location', 'B') +
            row('Depth', '10') + row('Origin', 'TECTONIC') + row('Mag', 'Ms 2.3'))
        pages = {PAGE: SimpleNamespace(content=table(HEADER + unlinked + SECOND).encode()),
                 'https://example.org/month/two.html': SimpleNamespace(text=details)}
        with output_directory(), patch.object(bulletin, 'sleep'), \
                patch.object(bulletin, 'requests_retry', side_effect=lambda url, **kw: pages[url]):
            data = bulletin.get_page(PAGE)
        self.assertEqual(data.event_type.tolist(), ['unspecified', 'TECTONIC'])
        self.assertEqual(data.mag_type.tolist(), ['unspecified', 'Ms'])
        self.assertEqual(data.datetime.iloc[1].isoformat(), '2023-05-31T16:01:35+00:00')

    def test_no_bulletin_is_an_explicit_error(self):
        with self.assertRaisesRegex(ValueError, 'No .*bulletin'):
            self.read_page(table(HEADER + row('Year', '1', '2', '3', '4', 'Site')))


if __name__ == '__main__':
    unittest.main()
