# /// script
# dependencies = [
#     "altair==6.4.0",
#     "dynaconf>=3.2",
#     "gcsfs>=2024.12.0",
#     "marimo",
#     "numpy==2.5.5",
#     "pandas==3.1.2",
#     "pyarrow>=23.0",
# ]
# requires-python = ">=3.14"
# ///

import marimo

__generated_with = "0.25.2"
app = marimo.App(width="medium")


@app.cell
def _():
    import marimo as mo

    return (mo,)


@app.cell(hide_code=True)
def header(mo):
    import datetime as dt

    import altair as alt
    import numpy as np
    import pandas as pd

    _header = mo.md(
        r"""
        # Meteorological Statistics Dashboard

        Interactive exploration of daily weather observations formatted according to
        `WeatherStationInndataSchema` and `ObservationInndataSchema` (`src/schemas/`).

        Use the toggle below to switch between synthetic test data and data from the
        configured bucket (`settings.inndata_dir`).
        """
    )
    _header
    return alt, dt, np, pd


@app.cell(hide_code=True)
def data_source_toggle(mo):
    data_source_toggle = mo.ui.switch(
        value=False,
        label="Use bucket data (`settings.inndata_dir`) instead of synthetic test data",
    )
    data_source_toggle
    return (data_source_toggle,)


@app.cell(hide_code=True)
def load_data(data_source_toggle, mo, np, pd):
    _EMPTY_STATIONS_COLS = [
        "id",
        "name",
        "shortName",
        "municipalityId",
        "municipality",
        "komm_nr",
        "countyId",
        "county",
        "fylke_nr",
        "countryCode",
        "masl",
        "geometry_coordinates",
        "validFrom",
        "validTo",
    ]
    _EMPTY_OBS_COLS = ["sourceId", "elementId", "observationTime", "value", "unit"]

    _use_bucket = data_source_toggle.value

    if _use_bucket:
        import os as _os
        import sys as _sys
        from pathlib import Path as _Path

        _repo_root = _Path(__file__).resolve().parent.parent
        _os.environ.setdefault("ROOT_PATH_FOR_DYNACONF", str(_repo_root / "config"))
        for _p in (str(_repo_root), str(_repo_root / "src")):
            if _p not in _sys.path:
                _sys.path.insert(0, _p)

        try:
            from config.config import settings as _settings
            from functions.file_abstraction import add_filename_to_path as _add_filename_to_path
            from functions.file_abstraction import get_dir_files as _get_dir_files
            from functions.file_abstraction import read_parquet_file as _read_parquet_file
            from functions.versions import get_latest_file_date as _get_latest_file_date

            _inndata_dir = _settings.inndata_dir
            _ws_base = _add_filename_to_path(
                _inndata_dir, f"{_settings.weather_stations_file_prefix}.parquet"
            )
            _latest_ws_file = _get_latest_file_date(_ws_base)
            _obs_files = sorted(
                [
                    f
                    for f in _get_dir_files(
                        _inndata_dir, prefix=_settings.observations_file_prefix
                    )
                    if str(f).endswith(".parquet")
                ],
                key=str,
            )

            if _latest_ws_file is not None:
                stations_df = _read_parquet_file(_latest_ws_file)
                stations_df["shortName"] = (
                    stations_df["shortName"]
                    .fillna(stations_df["name"])
                    .fillna(stations_df["id"])
                )
            else:
                stations_df = pd.DataFrame(columns=_EMPTY_STATIONS_COLS)

            if _obs_files:
                observations_df = pd.concat(
                    [_read_parquet_file(f) for f in _obs_files],
                    ignore_index=True,
                )
                observations_df["observationTime"] = pd.to_datetime(
                    observations_df["observationTime"], utc=True, errors="coerce"
                )
                observations_df = observations_df.sort_values(
                    by=["sourceId", "elementId", "observationTime"]
                ).reset_index(drop=True)
                observations_df["date"] = (
                    observations_df["observationTime"]
                    .dt.tz_convert("UTC")
                    .dt.normalize()
                    .dt.tz_localize(None)
                )
            else:
                observations_df = pd.DataFrame(columns=_EMPTY_OBS_COLS)
                observations_df["observationTime"] = pd.Series(
                    dtype="datetime64[us, UTC]"
                )
                observations_df["date"] = pd.Series(dtype="datetime64[ns]")

            if stations_df.empty or observations_df.empty:
                _missing_parts = []
                if _latest_ws_file is None:
                    _missing_parts.append(
                        f"no `{_settings.weather_stations_file_prefix}_pYYYY-MM-DD*.parquet` file"
                    )
                if not _obs_files:
                    _missing_parts.append(
                        f"no `{_settings.observations_file_prefix}*.parquet` files"
                    )
                _data_summary = mo.callout(
                    mo.md(
                        f"**Bucket dataset is empty or incomplete** at `{_inndata_dir}` "
                        f"({', '.join(_missing_parts)}). "
                        f"Loaded {len(stations_df)} weather station(s) and "
                        f"{len(observations_df):,} observation(s)."
                    ),
                    kind="warn",
                )
            else:
                _ws_name = str(_latest_ws_file).rstrip("/").rsplit("/", 1)[-1]
                _data_summary = mo.callout(
                    mo.md(
                        f"**Bucket dataset loaded** from `{_inndata_dir}`: "
                        f"{len(stations_df)} weather stations (`{_ws_name}`) · "
                        f"{len(observations_df):,} observations across {len(_obs_files)} file(s) · "
                        f"{observations_df['date'].min().date()} to {observations_df['date'].max().date()}"
                    ),
                    kind="success",
                )
        except Exception as _exc:
            stations_df = pd.DataFrame(columns=_EMPTY_STATIONS_COLS)
            observations_df = pd.DataFrame(columns=_EMPTY_OBS_COLS)
            observations_df["observationTime"] = pd.Series(dtype="datetime64[us, UTC]")
            observations_df["date"] = pd.Series(dtype="datetime64[ns]")
            _data_summary = mo.callout(
                mo.md(
                    f"**Failed to load bucket data:** `{type(_exc).__name__}: {_exc}`\n\n"
                    "Verify bucket permissions, credentials, and `config/settings.toml`, "
                    "or toggle back to synthetic test data."
                ),
                kind="danger",
            )
    else:
        _rng = np.random.default_rng(42)

        stations_df = pd.DataFrame(
            [
                {
                    "id": "SN18700",
                    "name": "OSLO - BLINDERN",
                    "shortName": "Oslo - Blindern",
                    "municipalityId": 301,
                    "municipality": "OSLO",
                    "komm_nr": "0301",
                    "countyId": 3,
                    "county": "OSLO",
                    "fylke_nr": "03",
                    "countryCode": "NO",
                    "masl": 94,
                    "geometry_coordinates": "[10.7201, 59.9423]",
                    "validFrom": pd.Timestamp("1937-01-01T00:00:00Z"),
                    "validTo": pd.NaT,
                },
                {
                    "id": "SN6865",
                    "name": "KONGSVINGER",
                    "shortName": "Kongsvinger",
                    "municipalityId": 3401,
                    "municipality": "KONGSVINGER",
                    "komm_nr": "3401",
                    "countyId": 34,
                    "county": "INNLANDET",
                    "fylke_nr": "34",
                    "countryCode": "NO",
                    "masl": 148,
                    "geometry_coordinates": "[12.0086, 60.1903]",
                    "validFrom": pd.Timestamp("1985-05-01T00:00:00Z"),
                    "validTo": pd.NaT,
                },
                {
                    "id": "SN50540",
                    "name": "BERGEN - FLORIDA",
                    "shortName": "Bergen - Florida",
                    "municipalityId": 4601,
                    "municipality": "BERGEN",
                    "komm_nr": "4601",
                    "countyId": 46,
                    "county": "VESTLAND",
                    "fylke_nr": "46",
                    "countryCode": "NO",
                    "masl": 12,
                    "geometry_coordinates": "[5.3327, 60.3830]",
                    "validFrom": pd.Timestamp("1949-01-01T00:00:00Z"),
                    "validTo": pd.NaT,
                },
                {
                    "id": "SN68860",
                    "name": "TRONDHEIM - VOLL",
                    "shortName": "Trondheim - Voll",
                    "municipalityId": 5001,
                    "municipality": "TRONDHEIM",
                    "komm_nr": "5001",
                    "countyId": 50,
                    "county": "TRØNDELAG",
                    "fylke_nr": "50",
                    "countryCode": "NO",
                    "masl": 127,
                    "geometry_coordinates": "[10.4540, 63.4107]",
                    "validFrom": pd.Timestamp("1923-07-01T00:00:00Z"),
                    "validTo": pd.NaT,
                },
                {
                    "id": "SN90450",
                    "name": "TROMSØ",
                    "shortName": "Tromsø",
                    "municipalityId": 5501,
                    "municipality": "TROMSØ",
                    "komm_nr": "5501",
                    "countyId": 55,
                    "county": "TROMS",
                    "fylke_nr": "55",
                    "countryCode": "NO",
                    "masl": 100,
                    "geometry_coordinates": "[18.9368, 69.6537]",
                    "validFrom": pd.Timestamp("1920-01-01T00:00:00Z"),
                    "validTo": pd.NaT,
                },
            ]
        )

        _station_profiles = {
            "SN18700": {"t_mean": 6.8, "t_amp": 11.2, "precip_prob": 0.42, "precip_scale": 5.2, "wind_mean": 3.4},
            "SN6865": {"t_mean": 5.2, "t_amp": 13.0, "precip_prob": 0.40, "precip_scale": 4.4, "wind_mean": 2.9},
            "SN50540": {"t_mean": 8.4, "t_amp": 7.4, "precip_prob": 0.68, "precip_scale": 9.8, "wind_mean": 4.6},
            "SN68860": {"t_mean": 5.9, "t_amp": 9.8, "precip_prob": 0.52, "precip_scale": 5.6, "wind_mean": 4.2},
            "SN90450": {"t_mean": 3.1, "t_amp": 8.6, "precip_prob": 0.58, "precip_scale": 5.1, "wind_mean": 5.1},
        }

        _dates = pd.date_range("2025-01-01", "2025-12-31", freq="D", tz="UTC")
        _day_of_year = _dates.day_of_year.to_numpy()
        _seasonal = np.sin(2 * np.pi * (_day_of_year - 105) / 365.0)
        _winter_factor = 1.0 - 0.35 * _seasonal

        _records = []
        for _sid, _prof in _station_profiles.items():
            _n = len(_dates)
            _mean_temp = _prof["t_mean"] + _prof["t_amp"] * _seasonal + _rng.normal(0, 2.7, _n)
            _spread = _rng.uniform(2.0, 5.5, _n)
            _min_temp = _mean_temp - _spread
            _max_temp = _mean_temp + _spread * _rng.uniform(0.8, 1.25, _n)

            _wet_days = _rng.random(_n) < np.clip(_prof["precip_prob"] * (0.9 + 0.15 * _winter_factor), 0.1, 0.85)
            _precip = np.where(_wet_days, _rng.gamma(1.6, _prof["precip_scale"], _n), 0.0)

            _wind = np.clip(_rng.gamma(3.2, _prof["wind_mean"] / 3.2, _n) * (0.85 + 0.25 * _winter_factor), 0.5, 28.0)

            for _i, _ts in enumerate(_dates):
                _records.extend(
                    [
                        {
                            "sourceId": _sid,
                            "elementId": "min(air_temperature P1D)",
                            "observationTime": _ts + pd.Timedelta(hours=18),
                            "value": round(float(_min_temp[_i]), 1),
                            "unit": "degC",
                        },
                        {
                            "sourceId": _sid,
                            "elementId": "mean(air_temperature P1D)",
                            "observationTime": _ts,
                            "value": round(float(_mean_temp[_i]), 1),
                            "unit": "degC",
                        },
                        {
                            "sourceId": _sid,
                            "elementId": "max(air_temperature P1D)",
                            "observationTime": _ts + pd.Timedelta(hours=18),
                            "value": round(float(_max_temp[_i]), 1),
                            "unit": "degC",
                        },
                        {
                            "sourceId": _sid,
                            "elementId": "sum(precipitation_amount P1D)",
                            "observationTime": _ts + pd.Timedelta(hours=6),
                            "value": round(float(_precip[_i]), 1),
                            "unit": "mm",
                        },
                        {
                            "sourceId": _sid,
                            "elementId": "max(wind_speed P1D)",
                            "observationTime": _ts,
                            "value": round(float(_wind[_i]), 1),
                            "unit": "m/s",
                        },
                    ]
                )

        observations_df = (
            pd.DataFrame(_records)
            .sort_values(by=["sourceId", "elementId", "observationTime"])
            .reset_index(drop=True)
        )
        observations_df["date"] = observations_df["observationTime"].dt.tz_convert("UTC").dt.normalize().dt.tz_localize(None)

        _data_summary = mo.callout(
            mo.md(
                f"**Synthetic dataset loaded:** {len(stations_df)} weather stations · "
                f"{len(observations_df):,} daily observations · "
                f"{observations_df['date'].min().date()} to {observations_df['date'].max().date()}"
            ),
            kind="info",
        )

    if not stations_df.empty:
        if stations_df["shortName"].duplicated().any():
            station_name_map = {
                f"{_name} ({_sid})": _sid
                for _name, _sid in zip(stations_df["shortName"], stations_df["id"])
            }
        else:
            station_name_map = dict(zip(stations_df["shortName"], stations_df["id"]))
    else:
        station_name_map = {}

    _data_summary
    return observations_df, station_name_map, stations_df


@app.cell(hide_code=True)
def station_filter(mo, station_name_map):
    _preferred_defaults = ["Oslo - Blindern", "Kongsvinger", "Bergen - Florida"]
    _default_stations = [s for s in _preferred_defaults if s in station_name_map]
    if not _default_stations and station_name_map:
        _default_stations = list(station_name_map.keys())[:3]

    station_selector = mo.ui.multiselect(
        options=station_name_map,
        value=_default_stations,
        label="Weather stations",
        full_width=True,
        disabled=not station_name_map,
    )
    station_selector
    return (station_selector,)


@app.cell(hide_code=True)
def date_filter(dt, mo, observations_df):
    if not observations_df.empty and observations_df["date"].notna().any():
        _min_date = observations_df["date"].min().date()
        _max_date = observations_df["date"].max().date()
        date_selector = mo.ui.date_range(
            start=_min_date,
            stop=_max_date,
            value=(_min_date, _max_date),
            label="Date range",
        )
    else:
        _fallback_date = dt.date.today()
        date_selector = mo.ui.date_range(
            start=_fallback_date,
            stop=_fallback_date,
            value=(_fallback_date, _fallback_date),
            label="Date range",
            disabled=True,
        )
    date_selector
    return (date_selector,)


@app.cell(hide_code=True)
def metric_filter(mo):
    element_labels = {
        "Mean temperature (°C)": "mean(air_temperature P1D)",
        "Min temperature (°C)": "min(air_temperature P1D)",
        "Max temperature (°C)": "max(air_temperature P1D)",
        "Precipitation (mm)": "sum(precipitation_amount P1D)",
        "Max wind speed (m/s)": "max(wind_speed P1D)",
    }

    metric_selector = mo.ui.dropdown(
        options=element_labels,
        value="Mean temperature (°C)",
        label="Comparison element",
    )
    metric_selector
    return (metric_selector,)


@app.cell(hide_code=True)
def filtered_data(
    date_selector,
    mo,
    observations_df,
    pd,
    station_selector,
    stations_df,
):
    _selected_ids = list(station_selector.value or [])
    _start_date = pd.Timestamp(date_selector.value[0])
    _end_date = pd.Timestamp(date_selector.value[1])

    filtered_stations_df = stations_df[stations_df["id"].isin(_selected_ids)].copy()

    if not observations_df.empty and not stations_df.empty:
        filtered_obs_df = observations_df[
            observations_df["sourceId"].isin(_selected_ids)
            & (observations_df["date"] >= _start_date)
            & (observations_df["date"] <= _end_date)
        ].merge(
            stations_df[["id", "shortName", "name", "komm_nr", "fylke_nr", "masl"]],
            left_on="sourceId",
            right_on="id",
            how="left",
        ).drop(columns=["id"])
    else:
        filtered_obs_df = pd.DataFrame(
            columns=[
                "sourceId",
                "elementId",
                "observationTime",
                "value",
                "unit",
                "date",
                "shortName",
                "name",
                "komm_nr",
                "fylke_nr",
                "masl",
            ]
        )

    if not filtered_obs_df.empty:
        daily_temp_df = (
            filtered_obs_df[
                filtered_obs_df["elementId"].isin(
                    [
                        "min(air_temperature P1D)",
                        "mean(air_temperature P1D)",
                        "max(air_temperature P1D)",
                    ]
                )
            ]
            .pivot_table(
                index=["sourceId", "shortName", "date"],
                columns="elementId",
                values="value",
                aggfunc="mean",
            )
            .reset_index()
            .rename(
                columns={
                    "min(air_temperature P1D)": "temp_min",
                    "mean(air_temperature P1D)": "temp_mean",
                    "max(air_temperature P1D)": "temp_max",
                }
            )
        )
        filter_summary = mo.md(
            f"Showing **{len(filtered_obs_df):,}** observations across "
            f"**{len(filtered_stations_df)}** station(s) from "
            f"**{_start_date.date()}** to **{_end_date.date()}**."
        )
    elif observations_df.empty or stations_df.empty:
        daily_temp_df = pd.DataFrame(
            columns=["sourceId", "shortName", "date", "temp_min", "temp_mean", "temp_max"]
        )
        filter_summary = mo.callout(
            mo.md("No data loaded for the selected source."),
            kind="warn",
        )
    else:
        daily_temp_df = pd.DataFrame(
            columns=["sourceId", "shortName", "date", "temp_min", "temp_mean", "temp_max"]
        )
        filter_summary = mo.callout(
            mo.md("Select at least one weather station to display charts and statistics."),
            kind="warn",
        )

    filter_summary
    return daily_temp_df, filtered_obs_df, filtered_stations_df


@app.cell(hide_code=True)
def kpi_summary(filtered_obs_df, mo):
    if not filtered_obs_df.empty:
        _t_mean = filtered_obs_df.loc[
            filtered_obs_df["elementId"] == "mean(air_temperature P1D)", "value"
        ].mean()
        _t_min = filtered_obs_df.loc[
            filtered_obs_df["elementId"] == "min(air_temperature P1D)", "value"
        ].min()
        _t_max = filtered_obs_df.loc[
            filtered_obs_df["elementId"] == "max(air_temperature P1D)", "value"
        ].max()
        _precip_total = filtered_obs_df.loc[
            filtered_obs_df["elementId"] == "sum(precipitation_amount P1D)", "value"
        ].sum()
        _wind_max = filtered_obs_df.loc[
            filtered_obs_df["elementId"] == "max(wind_speed P1D)", "value"
        ].max()

        kpi_output = mo.hstack(
            [
                mo.stat(
                    label="Mean temperature",
                    value=f"{_t_mean:.1f} °C",
                    caption="Daily average",
                    bordered=True,
                ),
                mo.stat(
                    label="Temperature range",
                    value=f"{_t_min:.1f} to {_t_max:.1f} °C",
                    caption="Extreme min / max",
                    bordered=True,
                ),
                mo.stat(
                    label="Total precipitation",
                    value=f"{_precip_total:,.0f} mm",
                    caption="Sum across selected stations",
                    bordered=True,
                ),
                mo.stat(
                    label="Peak wind speed",
                    value=f"{_wind_max:.1f} m/s",
                    caption="Daily max wind",
                    bordered=True,
                ),
            ],
            widths="equal",
            gap=0.75,
        )
    else:
        kpi_output = mo.md("No data selected.")

    kpi_output
    return


@app.cell(hide_code=True)
def temperature_chart(alt, daily_temp_df, mo):
    if not daily_temp_df.empty:
        _base = alt.Chart(daily_temp_df).encode(
            x=alt.X("date:T", title="Date"),
            color=alt.Color("shortName:N", title="Station"),
        )
        _band = _base.mark_area(opacity=0.18).encode(
            y=alt.Y("temp_min:Q", title="Air temperature (°C)"),
            y2="temp_max:Q",
        )
        _line = _base.mark_line(strokeWidth=1.8).encode(
            y=alt.Y("temp_mean:Q", title="Air temperature (°C)"),
            tooltip=[
                alt.Tooltip("shortName:N", title="Station"),
                alt.Tooltip("date:T", title="Date", format="%Y-%m-%d"),
                alt.Tooltip("temp_min:Q", title="Min (°C)", format=".1f"),
                alt.Tooltip("temp_mean:Q", title="Mean (°C)", format=".1f"),
                alt.Tooltip("temp_max:Q", title="Max (°C)", format=".1f"),
            ],
        )
        _temp_spec = (
            alt.layer(_band, _line)
            .properties(
                title="Daily air temperature (mean line with min–max range)",
                height=300,
                width="container",
            )
            .interactive(bind_y=False)
        )
        temp_chart = mo.ui.altair_chart(_temp_spec, chart_selection=False)
        temp_output = temp_chart
    else:
        temp_chart = None
        temp_output = mo.md("No temperature observations for the current filter.")

    temp_output
    return


@app.cell(hide_code=True)
def precipitation_chart(alt, filtered_obs_df, mo):
    if not filtered_obs_df.empty:
        _precip_monthly = (
            filtered_obs_df[
                filtered_obs_df["elementId"] == "sum(precipitation_amount P1D)"
            ]
            .assign(month=lambda df: df["date"].dt.to_period("M").dt.to_timestamp())
            .groupby(["month", "shortName"], as_index=False)["value"]
            .sum()
        )
        _precip_spec = (
            alt.Chart(_precip_monthly)
            .mark_bar(cornerRadiusTopLeft=2, cornerRadiusTopRight=2)
            .encode(
                x=alt.X("yearmonth(month):O", title="Month"),
                xOffset=alt.XOffset("shortName:N"),
                y=alt.Y("value:Q", title="Total precipitation (mm)"),
                color=alt.Color("shortName:N", title="Station"),
                tooltip=[
                    alt.Tooltip("shortName:N", title="Station"),
                    alt.Tooltip("yearmonth(month):O", title="Month"),
                    alt.Tooltip("value:Q", title="Total (mm)", format=".1f"),
                ],
            )
            .properties(
                title="Monthly total precipitation by station",
                height=280,
                width="container",
            )
        )
        precip_output = mo.ui.altair_chart(_precip_spec, chart_selection="point")
    else:
        precip_output = mo.md("No precipitation observations for the current filter.")

    precip_output
    return


@app.cell(hide_code=True)
def comparison_chart(alt, filtered_obs_df, metric_selector, mo):
    if not filtered_obs_df.empty and metric_selector.value is not None:
        _selected_element = metric_selector.value
        _comp_df = filtered_obs_df[filtered_obs_df["elementId"] == _selected_element].copy()
        _unit = _comp_df["unit"].iloc[0] if not _comp_df.empty else ""
        _comp_label = metric_selector.selected_key or _selected_element
        _comp_spec = (
            alt.Chart(_comp_df)
            .mark_boxplot(extent="min-max", size=34)
            .encode(
                x=alt.X("shortName:N", title="Station"),
                y=alt.Y("value:Q", title=f"{_comp_label}"),
                color=alt.Color("shortName:N", title="Station", legend=None),
                tooltip=[
                    alt.Tooltip("shortName:N", title="Station"),
                    alt.Tooltip("value:Q", title=f"Value ({_unit})", format=".1f"),
                ],
            )
            .properties(
                title=f"Distribution across stations — {_comp_label}",
                height=260,
                width="container",
            )
        )
        comparison_output = mo.ui.altair_chart(_comp_spec, chart_selection=False)
    else:
        comparison_output = mo.md("Select a station and element to compare distributions.")

    comparison_output
    return


@app.cell(hide_code=True)
def stations_table(filtered_stations_df, mo):
    if not filtered_stations_df.empty:
        _st_display = filtered_stations_df[
            [
                "id",
                "shortName",
                "municipality",
                "komm_nr",
                "county",
                "fylke_nr",
                "masl",
                "geometry_coordinates",
            ]
        ].rename(
            columns={
                "id": "Station ID",
                "shortName": "Name",
                "municipality": "Municipality",
                "komm_nr": "komm_nr",
                "county": "County",
                "fylke_nr": "fylke_nr",
                "masl": "Elevation (masl)",
                "geometry_coordinates": "Coordinates [lon, lat]",
            }
        )
        stations_table_output = mo.ui.table(
            _st_display,
            selection=None,
            pagination=False,
            label="Selected weather stations (WeatherStationInndataSchema)",
        )
    else:
        stations_table_output = mo.md("No weather stations selected.")

    stations_table_output
    return


@app.cell(hide_code=True)
def observations_table(filtered_obs_df, mo):
    if not filtered_obs_df.empty:
        _obs_display = filtered_obs_df[
            ["sourceId", "shortName", "elementId", "observationTime", "value", "unit"]
        ].copy()
        _obs_display["observationTime"] = _obs_display["observationTime"].dt.strftime("%Y-%m-%d %H:%M UTC")
        obs_table_output = mo.ui.table(
            _obs_display,
            selection=None,
            page_size=12,
            show_column_summaries=True,
            label="Daily observations (ObservationInndataSchema)",
        )
    else:
        obs_table_output = mo.md("No observations to display.")

    obs_table_output
    return


if __name__ == "__main__":
    app.run()
