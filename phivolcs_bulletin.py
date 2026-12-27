import sys, logging
import pandas as pd
import pytz
from io import StringIO
from math import isfinite
import re
from urllib3 import disable_warnings, exceptions
from bs4 import BeautifulSoup
from dateutil.parser import parse
from urllib.parse import urljoin, urlparse
from utils.requests_retry import requests_retry
from utils.exception_logging import exception_logging
from pathlib import Path
from tqdm import tqdm
from time import sleep
from charset_normalizer import detect
import argparse

disable_warnings(exceptions.InsecureRequestWarning)
sys.excepthook = exception_logging

def _bulletin_rows(soup):
    """Read event rows across table fragments, keeping each link with its row."""
    for tr in soup.select('table.MsoNormalTable tr'):
        cells = tr.find_all(['td', 'th'], recursive=False)
        if len(cells) != 6 or tr.find('table') is not None:
            continue
        values = [' '.join(cell.get_text().split()) for cell in cells]
        date = values[0].replace('\ufeff', '')
        # dateutil can interpret a bare year or a time as a full timestamp.
        if not re.search(r'\b\d{4}\b', date) or ':' not in date:
            continue
        try:
            utc = _convert_pst_to_utc(date)
            lat, lon, depth, mag = map(float, values[1:5])
        except (ValueError, OverflowError):
            logging.warning("Skipping malformed bulletin row: %s", values)
            continue
        if not (-90 <= lat <= 90 and -180 <= lon <= 180
                and isfinite(depth) and isfinite(mag) and values[5]):
            logging.warning("Skipping invalid bulletin row: %s", values)
            continue
        links = tr.find_all('a', href=True)
        href = links[-1]['href'].strip() if links else None
        yield utc, lat, lon, depth, mag, values[5], href


def get_page(page_url):
    """
    Return dataframe from web page (only for format of May 2018 onwards)
    """
    url_path = urlparse(page_url).path
    output_name = Path(url_path).stem
    logging.basicConfig(filename=f'logs/{output_name}.log', filemode='w',
        level=logging.INFO, format='%(levelname)s (%(asctime)s): %(message)s')
    # Send request and get content of bulletin web page
    page_request = requests_retry(page_url, verify_ssl=False)
    try:
        soup = BeautifulSoup(page_request.content, 'html5lib', 
                        from_encoding=detect(page_request.content)['encoding'])
    except AttributeError:
        raise IOError(f"No content found in {page_url}")
    columns = ['datetime', 'lat', 'lon', 'depth_km', 'mag', 'location',
               'event_links']
    df_phivolcs = pd.DataFrame(_bulletin_rows(soup), columns=columns)
    if df_phivolcs.empty:
        raise ValueError(f"No valid bulletin rows found in {page_url}")

    df_phivolcs = df_phivolcs.assign(mag_type=None, event_type=None)
    for i, href in enumerate(tqdm(df_phivolcs['event_links'],
                                  desc='Reading event info: ')):
        df_event_info = None
        if pd.notna(href) and href:
            event_url = urljoin(page_url, href.replace('\\', '/'))
            df_event_info = _get_event_info(event_url)
        if df_event_info is None:
            df_phivolcs.at[i,'event_type'] = df_phivolcs.at[i,'mag_type'] = \
                'unspecified'
        else:
            df_phivolcs.at[i,'event_type'] = df_event_info.at[1,'Origin']
            df_phivolcs.at[i,'mag_type'] = \
                df_event_info.at[1,'MagType & Mag'].split()[0]
            # Converting datetime values from local time to UTC
            df_phivolcs.at[i,'datetime'] = _convert_pst_to_utc(
                df_event_info.at[1,'Date/Time (PST)'])

        sleep(0.02) # time delay for tqdm progress bar
    
    df_phivolcs.drop(columns='event_links', inplace=True)
    # set option later with argparse
    df_phivolcs.to_csv(output_name + '.csv', encoding='windows-1252') 
    return df_phivolcs


def _get_event_info(event_link):
    """
    Returns dataframe of specific earthquake event information
    """
    event_page_request = requests_retry(event_link, verify_ssl=False)
    if event_page_request is None:
        return None
    
    event_soup = BeautifulSoup(event_page_request.text, 'html.parser')
    bulletin_table = event_soup.find_all('table', 
                                           attrs={'class': 'MsoNormalTable'})    
    # Table 1 = master table; Table 2 = event info; 
    # Table 3 = reported intensities; Table 4 = expected damage/aftershocks
    try:
        event_info_table = bulletin_table[1]
    except IndexError:
        logging.warning(f'\nCannot output event info from {event_link}')
        return None
    
    df_event_info = pd.read_html(StringIO(str(event_info_table)))[0]
    df_event_info = df_event_info.T # Transpose dataframe
    # Set header
    df_event_info = df_event_info[1:]
    df_event_info.columns = ['Date/Time (PST)', 'Location', 'Depth (km)',
                             'Origin', 'MagType & Mag']
    
    return df_event_info


def _convert_pst_to_utc(pst_datetime):
    """
    Convert datetime in Philippine Standard Time to UTC
    """
    # PHIVOLCS date/time format; example: 01 Apr 2000 - 12:00:00 AM
    pst_tz = pytz.timezone('Asia/Manila')
    pivs_datetime = parse(pst_datetime)
    pst_datetime = pst_tz.localize(pivs_datetime)
    utc_datetime = pst_datetime.astimezone(pytz.UTC)
    return utc_datetime


if __name__ == '__main__':
    df_phv = get_page(sys.argv[1])