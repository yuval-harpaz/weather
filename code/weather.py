import os
import pandas as pd
import ast
import json
import re
import requests
import sys
import numpy as np
import time
from glob import glob
import requests
from datetime import datetime, timedelta
import re
# https://data.gov.il/dataset/481
# https://ims.gov.il/sites/default/files/2023-01/API%20explanation_1.pdf
# https://ims.gov.il/he/ObservationDataAPI

ims_api_token = os.environ.get('IMS_API_TOKEN')
headers = {'Authorization': 'ApiToken '+ims_api_token}

def timing():
    """
    Measures and compares API response times for different query methods.
    
    Inputs:
        None (uses hardcoded test dates and station 121)
    
    Outputs:
        None (prints median response times for different query types to console)
    """
    from_date='2025-10-07'
    to_date='2025-10-10'
    url = [f'https://api.ims.gov.il/v1/envista/stations/121/data/1?from={from_date.replace("-","/")}&to={to_date.replace("-","/")}']
    url.append(f'https://api.ims.gov.il/v1/envista/stations/121/data?from={from_date.replace("-","/")}&to={to_date.replace("-","/")}')
    url.append(f'https://api.ims.gov.il/v1/envista/stations/121/data?from=2025/10/09&to={to_date.replace("-","/")}')
    times = np.zeros((5, len(url)))
    times[:] = np.nan
    for itry in range(5):
        for iurl in range(len(url)):
            t0 = time.time()
            response = requests.request("GET", url[iurl], headers=headers)
            t1 = time.time()
            # print(f'url {iurl} try {itry} time {t1 - t0:.2f} sec')
            time.sleep(0.2)
            txt = response.text.encode('utf8')
            if len(txt) == 0 or 'error.png' in str(txt):
                pass
            else:
                times[itry, iurl] = t1 - t0
        print(times[itry])
    print(f'median times for one channel: {np.nanmedian(times[:,0]):.2f} sec')
    print(f'median times for all channels: {np.nanmedian(times[:,1]):.2f} sec')
    print(f'median times for all channels one day: {np.nanmedian(times[:,2]):.2f} sec')

def update_stations(force=False):
    """
    Updates the stations CSV file with new stations from the IMS API.
    
    Inputs:
        None (reads from data/ims_stations.csv, fetches from IMS API)
    
    Outputs:
        None (updates data/ims_stations.csv if new stations are found)
    """
    url = 'https://api.ims.gov.il/v1/Envista/stations'
    response = requests.request("GET", url, headers=headers)
    if response.status_code != 200:
        raise Exception(f'IMS API returned status code {response.status_code}')
    data = json.loads(response.text.encode('utf8'))
    df_sta = pd.DataFrame(data)
    prev = pd.read_csv('data/ims_stations.csv')
    # look for new stations
    df_new = df_sta[~df_sta['stationId'].isin(prev['stationId'].values)]
    # IMS sometimes drops a station from the list altogether (Dec 2026: NEWE YAAR 186 and 323,
    # BEER SHEVA_20250506 59; the API then answers 204 for them). Their history is still in our
    # data files under their names, so the rows are kept, marked inactive, rather than lost.
    df_discontinued = prev[~prev['stationId'].isin(df_sta['stationId'].values)]
    gone = set(df_discontinued['stationId'])
    newly_gone = df_discontinued[df_discontinued['active'].astype(str) == 'True']
    if len(newly_gone) > 0:
        print('stations removed by IMS, kept as inactive:')
        print(newly_gone[['stationId', 'name']])
    # make sure station names are as before. IMS retires a station by adding the date to its name
    # (ELAT -> ELAT_20261208) and gives the plain name to a new station id; accept that and save.
    retired = []
    for ista in range(len(prev)):
        stationid = prev['stationId'].values[ista]
        if stationid in gone:
            continue
        name_prev = prev['name'].values[ista]
        name_new = df_sta['name'].values[df_sta['stationId'] == stationid][0]
        if name_prev != name_new:
            if re.fullmatch(re.escape(name_prev) + r'_\d{8}', name_new):
                # keep our name, so the data columns go on under it; the new station of that name
                # continues them (see station_segments). Both ids and coordinates are kept.
                print(f'station {stationid} {name_prev} retired by IMS (now {name_new}); keeping the name {name_prev}')
                retired.append(stationid)
                continue
            print(f'station name changed for id {stationid} from {name_prev} to {name_new}')
            raise Exception('station name changed, please check!')
        # make sure everything is as before
    new_columns = [col for col in df_sta.columns if col not in prev.columns]
    if len(new_columns) > 0:
        print('new columns found:')
        print(new_columns)
        raise Exception('new columns found, please check!')

    same_loc = [prev.columns[ii] == df_sta.columns[ii] for ii in range(len(prev.columns))]
    if not all(same_loc):
        raise Exception('columns order changed, cannot proceed to station tests!')
    
    filled = False
    for stationid in prev['stationId']:
        if stationid in retired or stationid in gone:
            continue
        station = prev['name'][prev['stationId'] == stationid].values[0]
        values_prev = prev[prev['stationId'] == stationid].values[0]
        values_new = df_sta[df_sta['stationId'] == stationid].values[0]
        for ival in range(len(values_prev)):
            if prev.columns[ival] == 'monitors' or prev.columns[ival] == 'StationTarget':
                continue
            if str(values_prev[ival]) == 'nan' and values_new[ival].replace('None','') == '':
                continue
            if str(values_prev[ival]) == 'nan':
                # a field IMS left empty and has now filled in (NAZARET_1m owner -> ims, Dec 2026)
                print(f'station {station} {prev.columns[ival]} filled in: {values_new[ival]}')
                filled = True
                continue
            if type(values_new[ival]) == dict:
                values_new[ival] = str(values_new[ival])
            elif str(values_new[ival]) == '':
                values_new[ival] = 'nan'
            if values_prev[ival] != values_new[ival]:
                print(f'station {station} {prev.columns[ival]} changed from {values_prev[ival]} to {values_new[ival]}')
                raise Exception('station values changed, please check!')
    for stationid in retired:
        row = df_sta['stationId'] == stationid
        for col in ('name', 'shortName'):
            df_sta.loc[row, col] = prev.loc[prev['stationId'] == stationid, col].values[0]
    if len(df_new) > 0 or len(retired) > 0 or len(newly_gone) > 0 or filled or force:
        kept = df_discontinued.assign(active=False)
        df_sta = (pd.concat([df_sta, kept], ignore_index=True)
                    .sort_values('stationId').reset_index(drop=True))
        df_sta.to_csv('data/ims_stations.csv', index=False)
        globals()['df_sta'] = pd.read_csv('data/ims_stations.csv')
    # A new id under a name we already have continues that name's data column: IMS replaced the
    # station, usually moving it a little (ELAT 64 -> 508, HAIFA PORT 26 -> 510). The old id may
    # have been renamed NAME_YYYYMMDD (kept under NAME above) or dropped from the list outright
    # (kept as inactive above) - either way its row still carries the name. The new id must be in
    # the activity list: its first data is where the shared name switches to it.
    act_ids = pd.read_csv('data/ims_activity.csv')['stationId'].values
    successors = [sid for sid, nm in zip(df_new['stationId'], df_new['name'])
                  if nm in set(prev['name']) and sid not in act_ids]
    for sid in successors:
        report_move(prev, df_sta, sid)
    if successors:
        print(f'adding stations {successors} (replacing retired ones of the same name) to the activity list')
        update_activity(station_ids=successors)
    # a successor added before it had any data (JERUSALEM GIVAT RAM 512, Dec 2026) has no start
    # date, so station_segments ignores it and goes on querying the retired id: retry until it has
    sta = pd.read_csv('data/ims_stations.csv')
    shared = sta['name'][sta['name'].duplicated(keep=False)]
    act = pd.read_csv('data/ims_activity.csv')
    pending = [int(sid) for sid, nm, e in zip(act['stationId'], act['name'], act['earliest'])
               if nm in set(shared) and not (isinstance(e, str) and e) and sid not in successors]
    if pending:
        print(f'stations {pending} replace retired ones but have no data yet; checking again')
        update_activity(station_ids=pending)
    for name in set(pd.read_csv('data/ims_stations.csv')['name'][
            lambda n: n.isin(sta['name'][sta['stationId'].isin(list(successors) + pending)])]):
        check_handover(name)


def _coords(loc):
    """(lat, lon) from the location field, a dict from the API or its str() from the csv."""
    if isinstance(loc, str):
        loc = ast.literal_eval(loc)
    lat, lon = loc.get('latitude'), loc.get('longitude')
    return (lat, lon) if lat is not None and lon is not None else None


def report_move(prev, df_new_list, sid):
    """Print how far a replacement station sits from the one(s) whose name it takes."""
    new = df_new_list[df_new_list['stationId'] == sid].iloc[0]
    here = _coords(new['location'])
    for _, old in prev[prev['name'] == new['name']].iterrows():
        there = _coords(old['location'])
        if here is None or there is None:
            dist = 'unknown distance'
        else:
            dy = (here[0] - there[0]) * 111.2
            dx = (here[1] - there[1]) * 111.2 * np.cos(np.radians(here[0]))
            dist = f'{np.hypot(dx, dy) * 1000:.0f} m away'
        print(f"station {new['name']}: new id {sid} replaces {old['stationId']}, {dist}")


def check_handover(name):
    """Warn when the ids sharing a name overlap in time. station_segments switches to the newer id
    at its first data, so readings the older id kept sending after that are not used."""
    act = pd.read_csv('data/ims_activity.csv')
    rows = act[(act['name'] == name) & act['earliest'].apply(lambda e: isinstance(e, str) and e != '')]
    rows = rows.sort_values('earliest')
    for (_, a), (_, b) in zip(rows.iloc[:-1].iterrows(), rows.iloc[1:].iterrows()):
        if isinstance(a['latest'], str) and a['latest'] > b['earliest']:
            print(f"warning: {name} ids {a['stationId']} and {b['stationId']} overlap from "
                  f"{b['earliest'][:16]} to {a['latest'][:16]}; {a['stationId']}'s readings "
                  f"after {b['earliest'][:16]} are not used")

df_sta = pd.read_csv('data/ims_stations.csv')


def unique_names(names):
    """Station names in order, each once. One name can belong to several station ids (IMS retired the
    old one and gave its name to a new one, e.g. ELAT 64 -> 508); their data shares one column."""
    return list(dict.fromkeys(names))


def activity_window(df_activity, name):
    """(earliest, latest) over all station ids with this name, as ISO strings ('' if unknown)."""
    rows = df_activity[df_activity['name'] == name]
    first = rows['earliest'].dropna().astype(str)
    last = rows['latest'].dropna().astype(str)
    return (first.min() if len(first) else '', last.max() if len(last) else '')


def station_segments(station, from_date, to_date=None):
    """Which station id(s) to query for a station name between from_date and to_date ('YYYY-MM-DD';
    to_date None = that one day). Returns [(stationId, monitors, start, end)]: start/end are IMS
    datetimes ('YYYY-MM-DDTHH:MM...', None = open). When several ids share the name, each covers
    from its first data (ims_activity.csv 'earliest') until the next one's first data."""
    rows = df_sta[df_sta['name'] == station]
    if len(rows) == 0:
        raise KeyError(f'station {station} not in data/ims_stations.csv')
    if len(rows) == 1:
        return [(rows['stationId'].values[0], rows['monitors'].values[0], None, None)]
    act = pd.read_csv('data/ims_activity.csv')
    starts = {}
    for sid in rows['stationId']:
        e = act['earliest'][act['stationId'] == sid].values
        if len(e) and isinstance(e[0], str) and e[0]:
            starts[sid] = e[0]
        else:
            print(f'warning: station {sid} ({station}) has no earliest date in ims_activity.csv, not used')
    order = sorted(starts, key=lambda sid: starts[sid])
    if not order:
        raise KeyError(f'no activity dates for station {station}')
    stop = (datetime.strptime(to_date or from_date, '%Y-%m-%d') + timedelta(days=1)).strftime('%Y-%m-%d')
    segs = []
    for i, sid in enumerate(order):
        start = None if i == 0 else starts[sid]
        end = starts[order[i + 1]] if i + 1 < len(order) else None
        if (start is None or start[:10] < stop) and (end is None or end[:10] >= from_date):
            segs.append((sid, rows['monitors'][rows['stationId'] == sid].values[0], start, end))
    return segs


def query_segments(station, from_date, to_date, fetch):
    """Run fetch(stationId, monitors, from_date, to_date) for each id that served this station name
    in the date range, keep each id's readings inside its own period, and join them."""
    segs = station_segments(station, from_date, to_date)
    if len(segs) == 1 and segs[0][2] is None and segs[0][3] is None:
        return fetch(segs[0][0], segs[0][1], from_date, to_date)
    out = None
    for sid, monitors, start, end in segs:
        f, t = from_date, to_date
        if to_date is not None:
            if start is not None:
                f = max(f, start[:10])
            if end is not None:
                t = min(t, (datetime.strptime(end[:10], '%Y-%m-%d') + timedelta(days=1)).strftime('%Y-%m-%d'))
        data = fetch(sid, monitors, f, t)
        if data is None:
            continue
        data = [d for d in data if (start is None or d['datetime'][:16] >= start[:16])
                and (end is None or d['datetime'][:16] < end[:16])]
        out = (out or []) + data
    return out


def update_regions(force=False):
    """
    Updates the regions CSV file with new regions from the IMS API.
    
    Inputs:
        force (bool): If True, saves the CSV even if no new regions are found.
    
    Outputs:
        None (updates data/ims_regions.csv if new regions are found or user approves changes)
    """
    url = 'https://api.ims.gov.il/v1/Envista/regions'
    response = requests.request("GET", url, headers=headers)
    data = json.loads(response.text.encode('utf8'))
    df_reg = pd.DataFrame(data)
    prev = pd.read_csv('data/ims_regions.csv')
    df_reg_new = df_reg[~df_reg['regionId'].isin(prev['regionId'].values)]
    # check that regions are the same
    station_changes = []  # collect all changes before deciding what to do
    for iregion in range(len(prev)):
        prev_stations = prev['stations'].values[iregion]
        prev_dicts = eval(prev_stations)
        prev_names = [p['name'] for p in prev_dicts]
        current_dicts = df_reg['stations'].values[iregion]
        current_names = [p['name'] for p in current_dicts]
        if set(current_names) != set(prev_names):
            region_name = prev['name'][iregion]
            added = [c for c in current_names if c not in prev_names]
            removed = [p for p in prev_names if p not in current_names]
            station_changes.append({
                'region': region_name,
                'added': added,
                'removed': removed,
            })
        regionid = prev['regionId'].values[iregion]
        name_prev = prev['name'].values[iregion]
        name_new = df_reg['name'].values[df_reg['regionId'] == regionid][0]
        if str(name_prev).replace('nan', 'None') != name_new:
            raise Exception(f"region name changed from '{name_prev}' to '{name_new}', please check!")

    if station_changes:
        print("\n=== Region station changes detected ===")
        has_removals = False
        for change in station_changes:
            print(f"\nRegion: {change['region']}")
            if change['added']:
                print(f"  Added stations:   {change['added']}")
            if change['removed']:
                print(f"  Removed stations: {change['removed']}")
                has_removals = True
        print()
        if has_removals:
            print("WARNING: Some stations were REMOVED from regions.")
            print("This may indicate discontinued stations or data reorganisation.")
            print("Steps to take:")
            print("  1. Check the IMS API or website to confirm the removal is intentional.")
            print("  2. Consider whether historical CSV data for those stations should be kept.")
            print("  3. Re-run with user approval below to update the regions CSV.")
        else:
            print("Only new stations were added (no removals). This is likely safe to accept.")
            print("Steps to take:")
            print("  1. Verify the new stations exist in ims_stations.csv (run update_stations()).")
            print("  2. Consider re-running data collection to backfill the new stations.")

        answer = input("Update data/ims_regions.csv with the new station lists? [y/N]: ").strip().lower()
        if answer == 'y':
            df_reg.to_csv('data/ims_regions.csv', index=False)
            print("data/ims_regions.csv updated.")
        else:
            raise Exception("region's list of stations changed, user chose not to update. Aborting.")
    elif len(df_reg_new) > 0 or force:
        df_reg.to_csv('data/ims_regions.csv', index=False)

def update_activity(new=False, ignore_old=True, station_ids=None):
    """
    Updates station activity data with earliest and latest observation times.
    
    Inputs:
        new (bool): If True, creates new activity DataFrame; if False, updates existing
                   data/ims_activity.csv. Default is False.
        ignore_old (bool): If True, ignores stations that were last active 2 years ago.
                           Ignored when station_ids is provided.
        station_ids (list of int, optional): If provided, only update (or append) these
                   specific station IDs. Missing stations are appended to the CSV.
    
    Outputs:
        None (saves updated data to data/ims_activity.csv)
    """
    if new:
        if ignore_old:
            raise Exception('ignore_old=True is not supported for new=True')
        df_activity = pd.DataFrame(columns=['stationId', 'name', 'earliest', 'latest'])
        df_activity['stationId'] = df_sta['stationId']
        df_activity['name'] = df_sta['name']
    else:
        df_activity = pd.read_csv('data/ims_activity.csv')

    if station_ids is not None:
        # Append any stations that are missing from the activity CSV
        for sid in station_ids:
            if sid not in df_activity['stationId'].values:
                sta_row = df_sta[df_sta['stationId'] == sid]
                if len(sta_row) == 0:
                    print(f'Warning: stationId {sid} not found in ims_stations.csv, skipping.')
                    continue
                new_row = {'stationId': sid, 'name': sta_row['name'].values[0], 'earliest': '', 'latest': ''}
                df_activity = pd.concat([df_activity, pd.DataFrame([new_row])], ignore_index=True)
                print(f'Appended stationId {sid} to activity list.')
        iactive = df_activity.index[df_activity['stationId'].isin(station_ids)].tolist()
    elif ignore_old:
        current_year = datetime.now().year
        iactive = np.where(df_activity['latest'] > f'{current_year-2}')[0]
    else:
        iactive = range(len(df_sta))

    for ista in iactive:
        stationid = df_activity.at[ista, 'stationId']
        # check earliest if not empty cell
        if type(df_activity.at[ista, 'earliest']) != str or len(df_activity.at[ista, 'earliest']) == 0:
            url = f'https://api.ims.gov.il/v1/envista/stations/{stationid}/data/1/earliest'
            for itry in range(10):
                response = requests.request("GET", url, headers=headers)
                txt = response.text.encode('utf8')
                try:
                    data = json.loads(txt)
                    df_activity.at[ista, 'earliest'] = data['data'][0]['datetime']
                    break
                except (json.JSONDecodeError, KeyError, IndexError):
                    # df_activity.at[ista, 'earliest'] = ''
                    time.sleep(0.3)
        url = f'https://api.ims.gov.il/v1/envista/stations/{stationid}/data/1/latest'
        # always fetch latest when targeting specific stations, otherwise only for recently active ones
        if station_ids is not None or str(df_activity.at[ista, 'latest']) > '2025-01-01T00:00:00':
            fail = False
            for itry in range(40):
                response = requests.request("GET", url, headers=headers)
                txt = response.text.encode('utf8')
                try:
                    data = json.loads(txt)
                    df_activity.at[ista, 'latest'] = data['data'][0]['datetime']
                    fail = False
                    break
                except (json.JSONDecodeError, KeyError, IndexError):
                    # df_activity.at[ista, 'latest'] = ''
                    fail = True
                    time.sleep(0.1)
            if fail:
                print(f'failed to get latest for station {stationid}')
        msg = f'checking activity for station {ista+1}/{len(iactive)}'
        print(f'\r{msg:<80}', end='', flush=True)
    print()  # Final newline after loop completes
    df_activity = df_activity.sort_values('stationId').reset_index(drop=True)
    df_activity.to_csv('data/ims_activity.csv', index=False)
   
def query_rain(station='HAFEZ HAYYIM', from_date='2025-10-07', to_date='2025-10-10', monitor='Rain'):
    """
    Queries rain data from IMS API for a specific station and date range.
    
    Inputs:
        station (str): Station name (e.g., 'HAFEZ HAYYIM'). Default is 'HAFEZ HAYYIM'.
        from_date (str): Start date in 'YYYY-MM-DD' format. Default is '2025-10-07'.
        to_date (str): End date in 'YYYY-MM-DD' format, or None for daily query. Default is '2025-10-10'.
        monitor (str): Monitor type ('Rain' or 'Rain_1_min'). Default is 'Rain'.
    
    Outputs:
        list or None: List of dictionaries containing rain data from API, or None if station 
                     doesn't have the specified monitor or query fails.
    """
    return query_segments(station, from_date, to_date,
                          lambda sid, mons, f, t: _query_rain_id(sid, mons, f, t, monitor, station))


def _query_rain_id(stationid, monitors, from_date, to_date, monitor, station):
    if not f"'{monitor}'" in monitors:
        print(f'station {station} has no {monitor} monitor')
        return None
    irain = monitors.index(f"'{monitor}'")
    tmp = monitors[:irain]  # find which channel has name 'Rain'
    channel = int(tmp[::-1][tmp[::-1].index(","):tmp[::-1].index(":'dI")][1:].strip()[::-1]) # find last '
    if to_date is None:  # daily
        date = from_date
        url = f'https://api.ims.gov.il/v1/envista/stations/{stationid}/data/{channel}/daily/{date[:4]}/{date[5:7]}/{date[8:10]}'
    else:
        url = f'https://api.ims.gov.il/v1/envista/stations/{stationid}/data/{channel}?from={from_date.replace("-","/")}&to={to_date.replace("-","/")}'
    data = None
    for itry in range(10):
        try:
            response = requests.request("GET", url, headers=headers)
        except:
            print(f'failed to get data from {url}')
            continue
        txt = response.text.encode('utf8')
        if len(txt) == 0 or 'error.png' in str(txt):
            time.sleep(0.1)
        else:
            if b'Rain' in txt:
                data = json.loads(txt)
                data = data['data']
                break
            else:
                print(f'strangest txt, no Rain and no error.png: {txt}')
    return data

def hour_vector(from_date, to_date):
    """
    Generates a list of hourly timestamps between two dates.
    
    Inputs:
        from_date (str): Start date in 'YYYY-MM-DD' format
        to_date (str): End date in 'YYYY-MM-DD' format
    
    Outputs:
        list: List of datetime strings in 'YYYY-MM-DD HH:MM' format for each hour 
             between from_date and to_date (inclusive)
    """
    date_format = "%Y-%m-%d"
    start_date = datetime.strptime(from_date, date_format)
    end_date = datetime.strptime(to_date, date_format)
    delta = end_date - start_date
    hours = []
    for i in range(delta.days + 1):
        day = start_date + timedelta(days=i)
        for h in range(24):
            hours.append((day + timedelta(hours=h)).strftime("%Y-%m-%d %H:%M"))
    return hours

def rain_1h(stations=None, from_date='2025-10-07', to_date='2025-10-10', save_csv=True):
    """
    Collects and aggregates hourly rain data for specified stations and date range.
    
    Inputs:
        stations (list or None): List of station names to query. If None, queries all stations.
                                Default is None.
        from_date (str): Start date in 'YYYY-MM-DD' format. Default is '2025-10-07'.
        to_date (str): End date in 'YYYY-MM-DD' format. Default is '2025-10-10'.
        save_csv (bool or str): If True, saves to default CSV path; if string, uses as custom path;
                               if False, doesn't save. Default is True.
    
    Outputs:
        pandas.DataFrame: DataFrame with 'datetime' column and one column per station containing 
                         hourly rain amounts in mm. Saves to CSV file in data/ directory.
    """
    
    if from_date[5:] == '01-01' and to_date[5:] == '12-31':
        yearly = True
        year = from_date[:4]
        if type(save_csv) == bool:
            if save_csv:
                opcsv = f'data/rain_{year}.csv'
            else:
                opcsv = ''
        elif type(save_csv) == str:
            opcsv = save_csv
        else:
            opcsv = ''
    else:
        yearly = False
        year = None
        if type(save_csv) == bool:
            if save_csv:
                opcsv = f'data/rain_{from_date}_to_{to_date}.csv'
            else:
                opcsv = ''
        elif type(save_csv) == str:
            opcsv = save_csv
        else:
            opcsv = ''
    df_activity = pd.read_csv('data/ims_activity.csv')
    hours = hour_vector(from_date, to_date)
    # if hours extend beyond now, limit to now
    now_str = datetime.now().strftime("%Y-%m-%d %H:%M")
    if hours[-1] > now_str:
        hours = [h for h in hours if h <= now_str]
    if stations is None:
        stations = unique_names(df_sta['name'].values)
    # for station in stations:
    #     df_rain[station] = 0.0
    if os.path.exists(opcsv):
        df_rain = pd.read_csv(opcsv)
    else:
        df_rain = pd.DataFrame(columns=['datetime'])
        df_rain['datetime'] = hours
        if save_csv:
            df_rain.to_csv(opcsv, index=False)
    count = 0
    for station in stations:
        count += 1
        if yearly and year < '2017' and '_1m' in station:
            # msg = f'skipping {station} before 2017'
            # print(f'\r{msg:<80}', end='', flush=True)
            continue
        t1 = time.time()
        if save_csv:
            df_rain = pd.read_csv(opcsv)
        
        if station in df_rain.columns:
            msg = f'{station} already in rain data'
            print(f'\r{msg:<80}', end='', flush=True)
            continue
        # check if station has Rain monitor
        monitors = ' '.join(df_sta['monitors'].values[df_sta['name'] == station])
        if "'Rain'" not in monitors and "'Rain_1_min'" not in monitors:
            msg = f'skipping {station} no Rain monitor'
            print(f'\r{msg:<80}', end='', flush=True)
            continue

        earliest, latest = activity_window(df_activity, station)
        if from_date < '2026':  # don't skip stations active in 2026
            if from_date > latest or to_date < earliest:
                msg = f'skipping inactive {station}'
                print(f'\r{msg:<80}', end='', flush=True)
                continue
        if '_1m' in station:
            monitor = 'Rain_1_min'
        else:
            monitor = 'Rain'
        data = query_rain(station=station, from_date=from_date, to_date=to_date, monitor=monitor)
        if data is None:
            msg = f'None data for {station}!'
            print(f'\r{msg:<80}')
            continue
        # if monitor == 'Rain_1_min':
        data = [d for d in data if d['channels'][0]['value'] > 0]
        if len(data) == 0:
            continue
        data = [d for d in data if d['channels'][0]['valid'] == True and d['channels'][0]['status'] == 1]
        if len(data) == 0:
            continue
        df_rain[station] = np.nan
        for idata in range(len(data)):
            date_time = data[idata]['datetime'][:16].replace('T', ' ')
            date_time = date_time[:-3]+':00'  # round to hour
            row = np.where(df_rain['datetime'].values == date_time)[0][0]
            if data[idata]['channels'][0]['valid'] == True and data[idata]['channels'][0]['status'] == 1:
                value = np.round(data[idata]['channels'][0]['value'], 1)
                df_rain.at[row, station] = np.nansum([df_rain.at[row, station], value])
        t2 = time.time()
        if yearly:
            msg = f'updated {from_date[:4]} rain for {station} {t2 - t1:.2f}s ({count}/{len(stations)})'
        else:
            msg = f'updated rain for {station} {t2 - t1:.2f}s ({count}/{len(stations)})'
        print(f'\r{msg:<80}', end='', flush=True)
        if save_csv:
            df_rain.to_csv(opcsv, index=False)
    print()  # Final newline after loop completes
    return df_rain

def round_data(file):
    """
    Rounds all floats in a CSV file to 1 decimal place using text manipulation.
    Uses proper mathematical rounding (not truncation).
    """
    def round_match(match):
        """Replacement function that properly rounds the float."""
        num_str = match.group(0)
        rounded = round(float(num_str), 1)
        return f'{rounded:.1f}'
    # Calculate sums before rounding
    df0 = pd.read_csv(file)
    sums0 = np.round(np.nansum(df0.values[:,1:], axis=0).astype(float), 1)
    with open(file, 'r') as f:
        text = f.read()
    # Match floats with 2+ decimal places and round them properly
    result = re.sub(r'\d+\.\d{2,}', round_match, text)
    with open('tmp.csv', 'w') as f:
        f.write(result)
    # Calculate sums after rounding
    df1 = pd.read_csv('tmp.csv')
    sums1 = np.round(np.nansum(df1.values[:,1:], axis=0).astype(float), 1)
    if np.all(sums0 == sums1):
        os.remove(file)
        os.rename('tmp.csv', file)
    else:
        print('Sums do not match, file not overwritten')
        os.remove('tmp.csv')


def query_temp(station='HAFEZ HAYYIM', from_date='2025-10-07', to_date='2025-10-10', monitor='TDmin'):
    """
    Queries temperature data from IMS API for a specific station and date range.
    
    Inputs:
        station (str): Station name (e.g., 'HAFEZ HAYYIM'). Default is 'HAFEZ HAYYIM'.
        from_date (str): Start date in 'YYYY-MM-DD' format. Default is '2025-10-07'.
        to_date (str): End date in 'YYYY-MM-DD' format. Default is '2025-10-10'.
        monitor (str): Monitor type ('TDmin' or 'TDmax'). Default is 'TDmin'.
    
    Outputs:
        list or None: List of dictionaries containing temperature data from API, or None if station 
                     doesn't have the specified monitor or query fails.
    """
    return query_segments(station, from_date, to_date,
                          lambda sid, mons, f, t: _query_temp_id(sid, mons, f, t, monitor))


def _query_temp_id(stationid, monitors, from_date, to_date, monitor):
    if not f"'{monitor}'" in monitors:
        return None
    imonitor = monitors.index(f"'{monitor}'")
    tmp = monitors[:imonitor]
    channel = int(tmp[::-1][tmp[::-1].index(","):tmp[::-1].index(":'dI")][1:].strip()[::-1])
    url = f'https://api.ims.gov.il/v1/envista/stations/{stationid}/data/{channel}?from={from_date.replace("-","/")}&to={to_date.replace("-","/")}'
    data = None
    for itry in range(10):
        try:
            response = requests.request("GET", url, headers=headers)
        except Exception:
            time.sleep(0.2)
            continue
        txt = response.text.encode('utf8')
        if len(txt) == 0 or 'error.png' in str(txt):
            time.sleep(0.1)
        else:
            try:
                data = json.loads(txt)
                data = data['data']
                break
            except (json.JSONDecodeError, KeyError):
                break
    return data


def temp_1h(monitor='TDmin', stations=None, from_date='2025-01-01', to_date='2025-12-31', save_csv=True):
    """
    Collects hourly temperature data for specified stations and date range.
    
    Inputs:
        monitor (str): Temperature monitor type ('TDmin' or 'TDmax'). Default is 'TDmin'.
        stations (list or None): List of station names to query. If None, queries all stations.
        from_date (str): Start date in 'YYYY-MM-DD' format. Default is '2025-01-01'.
        to_date (str): End date in 'YYYY-MM-DD' format. Default is '2025-12-31'.
        save_csv (bool or str): If True, saves to default CSV path; if string, uses as custom path;
                               if False, doesn't save. Default is True.
    
    Outputs:
        pandas.DataFrame: DataFrame with 'datetime' column and one column per station containing 
                         hourly temperature values. Saves to CSV file in data/ directory.
    """
    monitor_prefix = 'temp_min' if monitor == 'TDmin' else 'temp_max'
    
    if from_date[5:] == '01-01' and to_date[5:] == '12-31':
        yearly = True
        year = from_date[:4]
        if isinstance(save_csv, bool):
            if save_csv:
                opcsv = f'data/{monitor_prefix}_{year}.csv'
            else:
                opcsv = ''
        elif isinstance(save_csv, str):
            opcsv = save_csv
        else:
            opcsv = ''
    else:
        yearly = False
        year = None
        if isinstance(save_csv, bool):
            if save_csv:
                opcsv = f'data/{monitor_prefix}_{from_date}_to_{to_date}.csv'
            else:
                opcsv = ''
        elif isinstance(save_csv, str):
            opcsv = save_csv
        else:
            opcsv = ''
    
    df_activity = pd.read_csv('data/ims_activity.csv')
    hours = hour_vector(from_date, to_date)
    # if hours extend beyond now, limit to now
    now_str = datetime.now().strftime("%Y-%m-%d %H:%M")
    if hours[-1] > now_str:
        hours = [h for h in hours if h <= now_str]
    if stations is None:
        stations = unique_names(df_sta['name'].values)
    
    if os.path.exists(opcsv):
        df_temp = pd.read_csv(opcsv)
    else:
        df_temp = pd.DataFrame(columns=['datetime'])
        df_temp['datetime'] = hours
        if save_csv:
            df_temp.to_csv(opcsv, index=False)
    
    count = 0
    for station in stations:
        count += 1
        # Skip _1m stations for temperature
        if '_1m' in station:
            continue
        t1 = time.time()
        if save_csv:
            df_temp = pd.read_csv(opcsv)
        
        if station in df_temp.columns:
            msg = f'{station} already in {monitor} data'
            print(f'\r{msg:<80}', end='', flush=True)
            continue
        
        # check if station has the temperature monitor
        monitors_str = ' '.join(df_sta['monitors'].values[df_sta['name'] == station])
        if f"'{monitor}'" not in monitors_str:
            continue
        
        earliest, latest = activity_window(df_activity, station)
        if from_date < '2026':
            if from_date > latest or to_date < earliest:
                continue
        
        data = query_temp(station=station, from_date=from_date, to_date=to_date, monitor=monitor)
        if data is None:
            continue
        
        # Filter valid data
        data = [d for d in data if d['channels'][0]['valid'] == True and d['channels'][0]['status'] == 1]
        if len(data) == 0:
            continue
        
        df_temp[station] = np.nan
        for idata in range(len(data)):
            date_time = data[idata]['datetime'][:16].replace('T', ' ')
            date_time = date_time[:-3]+':00'  # round to hour
            row_idx = np.where(df_temp['datetime'].values == date_time)[0]
            if len(row_idx) == 0:
                continue
            row = row_idx[0]
            value = np.round(data[idata]['channels'][0]['value'], 1)
            # For TDmin keep minimum, for TDmax keep maximum
            current = df_temp.at[row, station]
            if np.isnan(current):
                df_temp.at[row, station] = value
            elif monitor == 'TDmin' and value < current:
                df_temp.at[row, station] = value
            elif monitor == 'TDmax' and value > current:
                df_temp.at[row, station] = value
        
        t2 = time.time()
        if yearly:
            msg = f'updated {from_date[:4]} {monitor} for {station} {t2 - t1:.2f}s ({count}/{len(stations)})'
        else:
            msg = f'updated {monitor} for {station} {t2 - t1:.2f}s ({count}/{len(stations)})'
        print(f'\r{msg:<80}', end='', flush=True)
        if save_csv:
            df_temp.to_csv(opcsv, index=False)
    
    print()  # Final newline after loop completes
    return df_temp


def query_monitor(station, from_date, to_date, monitor):
    """
    Queries a generic monitor channel from the IMS API for a station and date range.

    Inputs:
        station (str): Station name.
        from_date (str): Start date 'YYYY-MM-DD'.
        to_date (str): End date 'YYYY-MM-DD'.
        monitor (str): Monitor name as it appears in the stations metadata (e.g. 'Grad', 'RH', 'WS', 'WD').

    Outputs:
        list or None: List of data dicts from the API, or None on failure / missing monitor.
    """
    return query_segments(station, from_date, to_date,
                          lambda sid, mons, f, t: _query_monitor_id(sid, mons, f, t, monitor))


def _query_monitor_id(stationid, monitors, from_date, to_date, monitor):
    if f"'{monitor}'" not in monitors:
        return None
    imonitor = monitors.index(f"'{monitor}'")
    tmp = monitors[:imonitor]
    channel = int(tmp[::-1][tmp[::-1].index(","):tmp[::-1].index(":'dI")][1:].strip()[::-1])
    url = (f'https://api.ims.gov.il/v1/envista/stations/{stationid}/data/{channel}'
           f'?from={from_date.replace("-","/")}&to={to_date.replace("-","/")}')
    data = None
    for itry in range(10):
        try:
            response = requests.request("GET", url, headers=headers)
        except Exception:
            time.sleep(0.2)
            continue
        txt = response.text.encode('utf8')
        if len(txt) == 0 or 'error.png' in str(txt):
            time.sleep(0.1)
        else:
            try:
                data = json.loads(txt)
                data = data['data']
                break
            except (json.JSONDecodeError, KeyError):
                break
    return data


def monitor_1h(monitor='Grad', stations=None, from_date='2026-01-01', to_date='2026-12-31', save_csv=True):
    """
    Collects and aggregates hourly data for a generic monitor (e.g. Grad, RH, WS, WD)
    by averaging all valid sub-hourly readings that fall within each 1-hour bin.

    Inputs:
        monitor (str): Monitor name as in IMS metadata (e.g. 'Grad', 'RH', 'WS', 'WD').
        stations (list or None): Station names to query. None means all stations.
        from_date (str): Start date 'YYYY-MM-DD'.
        to_date (str): End date 'YYYY-MM-DD'.
        save_csv (bool or str): True → auto path; str → custom path; False → no save.

    Outputs:
        pandas.DataFrame: 'datetime' column + one column per station with hourly averages.
    """
    monitor_prefix = monitor.lower()

    if from_date[5:] == '01-01' and to_date[5:] == '12-31':
        yearly = True
        year = from_date[:4]
        if isinstance(save_csv, bool):
            opcsv = f'data/{monitor_prefix}_{year}.csv' if save_csv else ''
        elif isinstance(save_csv, str):
            opcsv = save_csv
        else:
            opcsv = ''
    else:
        yearly = False
        year = None
        if isinstance(save_csv, bool):
            opcsv = f'data/{monitor_prefix}_{from_date}_to_{to_date}.csv' if save_csv else ''
        elif isinstance(save_csv, str):
            opcsv = save_csv
        else:
            opcsv = ''

    df_activity = pd.read_csv('data/ims_activity.csv')
    hours = hour_vector(from_date, to_date)
    now_str = datetime.now().strftime("%Y-%m-%d %H:%M")
    if hours[-1] > now_str:
        hours = [h for h in hours if h <= now_str]
    if stations is None:
        stations = unique_names(df_sta['name'].values)

    if opcsv and os.path.exists(opcsv):
        df_out = pd.read_csv(opcsv)
    else:
        df_out = pd.DataFrame({'datetime': hours})
        if opcsv and save_csv:
            df_out.to_csv(opcsv, index=False)

    count = 0
    for station in stations:
        count += 1
        if '_1m' in station:
            continue
        t1 = time.time()
        if opcsv and save_csv:
            df_out = pd.read_csv(opcsv)

        if station in df_out.columns:
            msg = f'{station} already in {monitor} data'
            print(f'\r{msg:<80}', end='', flush=True)
            continue

        monitors_str = ' '.join(df_sta['monitors'].values[df_sta['name'] == station])
        if f"'{monitor}'" not in monitors_str:
            continue

        earliest, latest = activity_window(df_activity, station)
        if from_date < '2026':
            if from_date > latest or to_date < earliest:
                continue

        data = query_monitor(station=station, from_date=from_date, to_date=to_date, monitor=monitor)
        if data is None:
            continue

        data = [d for d in data if d['channels'][0]['valid'] == True and d['channels'][0]['status'] == 1]
        if len(data) == 0:
            continue

        # Accumulate values per hour bin then average
        df_out[station] = np.nan
        hour_vals = {}  # datetime_str -> list of values
        for idata in range(len(data)):
            date_time = data[idata]['datetime'][:16].replace('T', ' ')
            date_time = date_time[:-3] + ':00'  # round to hour
            value = data[idata]['channels'][0]['value']
            hour_vals.setdefault(date_time, []).append(value)

        for date_time, vals in hour_vals.items():
            row_idx = np.where(df_out['datetime'].values == date_time)[0]
            if len(row_idx) == 0:
                continue
            df_out.at[row_idx[0], station] = np.round(np.mean(vals), 2)

        t2 = time.time()
        label = from_date[:4] if yearly else ''
        msg = f'updated {label} {monitor} for {station} {t2 - t1:.2f}s ({count}/{len(stations)})'
        print(f'\r{msg:<80}', end='', flush=True)
        if opcsv and save_csv:
            df_out.to_csv(opcsv, index=False)

    print()
    return df_out


def smooth(vector, window=24*6, method='conv'):
    offset =np.ceil(window/2) - 1
    vector[np.isnan(vector)] = 0
    if method == 'conv':
        smoothed = np.convolve(vector, np.ones(window)/window, mode='same')
    elif method == 'sum':
        smoothed = vector.copy()
        for ii in range(int(offset), len(vector) - int(window-offset)):
            smoothed[ii] = np.sum(vector[ii-int(offset):ii+int(offset)+1])
    else:
        smoothed = vector.copy()
        for ii in range(offset, len(vector) - (window-offset)):
            smoothed[ii] = np.mean(vector[ii-offset:ii+offset+1])
    return smoothed

if __name__ == '__main__':
    # update_stations()
    # update_regions()
    # # update_activity()
    # example query
    if len(sys.argv) == 1:
        print('Query rain data between dates. examples:')
        print('python weather.py 2023-10-01 2023-10-10')
        print('python weather.py 2023')
    else:
        if len(sys.argv) == 2:
            year = sys.argv[1]
            from_date = f'{year}-01-01'
            to_date = f'{year}-12-31'
        elif len(sys.argv) == 3:
            from_date = sys.argv[1]
            to_date = sys.argv[2]
        else:
            raise Exception('invalid arguments')
        df_all = rain_1h(from_date=from_date, to_date=to_date)

        # print(np.sum(df_all.values[:,1:], axis=0))

    # data = query_rain(station='HAFEZ HAYYIM', from_date='2023-10-01', to_date='2023-10-10', monitor='Rain')
    # data1m = query_rain(station='HAFEZ HAYYIM_1m', from_date='2023-10-01', to_date='2023-10-10', monitor='Rain_1_min')
    # df_HH = rain_1h(stations=['HAFEZ HAYYIM', 'HAFEZ HAYYIM_1m'], from_date='2023-10-01', to_date='2023-10-10')
    # df_all = rain_1h(from_date='2023-10-01', to_date='2023-10-10')
    # df_all.to_csv('~/Documents/ims.csv', index=False)
    # print(np.sum(df_all.values[:,1:], axis=0))

# def shrink_rain_data(year='2024'):
#     """
#     Removes rows with all NaN values from yearly rain data to reduce file size.
#     Inputs:
#         year (str): Year to process (e.g., '2024'). Default is '2024'.
#     Outputs:
#         pandas.DataFrame: DataFrame with only rows containing at least one non-NaN rain value
#     """
#     df_rain = pd.read_csv(f'data/rain_{year}.csv')
#     rows_to_keep = np.isnan(df_rain.iloc[:, 1:]).all(axis=1) == False
#     df_rain = df_rain[rows_to_keep]
#     return df_rain