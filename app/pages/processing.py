import streamlit as st
import pandas as pd
import zipfile
import time
import io
import re
from datetime import datetime
from google.cloud import bigquery
from openpyxl.utils import get_column_letter
from openpyxl.styles import Font, PatternFill, Alignment
from openpyxl.chart import LineChart, Reference

# Import your custom app modules
from app.data.processor import get_bq_client
from app.utils.config import PROJECT_ID, DATASET_ID, MASTER_VIEW


# =============================================================================
# HELPER FUNCTIONS FOR FULL PROJECT & BANK EXCEL EXPORTS
# =============================================================================

def natural_sort_key(text):
    """Sorts strings containing numbers logically (e.g., T1, T2, T10)."""
    return tuple((0, int(c)) if c.isdigit() else (1, str(c).lower()) for c in re.split(r'(\d+)', str(text)))


def sanitize_sheet_name(name, existing_names):
    """Enforces Excel's 31-character tab limit and strips forbidden characters."""
    clean = re.sub(r'[:\\/?*\[\]]', '_', str(name)).strip() or "Sheet"
    base = clean[:28]
    candidate = clean[:31]
    counter = 1
    while candidate in existing_names:
        candidate = f"{base}_{counter}"
        counter += 1
    existing_names.add(candidate)
    return candidate


def fetch_full_project_data(client, project_id, include_masked=False):
    """
    Pulls the entire historical dataset for a project from MASTER_VIEW
    (no 35-day cutoff, supports alphanumeric phases, and works for archived jobs).
    """
    root_job_id = str(project_id).split('-')[0].strip()

    phase_sql = ""
    phase_match = re.search(r'(?i)Phase\s*([A-Za-z0-9]+)', str(project_id))
    if phase_match:
        target_phase = phase_match.group(1).upper()
        phase_sql = f"AND UPPER(TRIM(CAST(Phase AS STRING))) = '{target_phase}'"

    exclusions = ["'FALSE'", "'BADDATA'"]
    if not include_masked:
        exclusions.append("'MASKED'")
    exclusion_str = ", ".join(exclusions)

    query = f"""
        SELECT 
            Project as Raw_Project_Name,
            NodeNum,
            temperature,
            timestamp,
            COALESCE(NULLIF(TRIM(CAST(Location AS STRING)), ''), 'Unassigned') as Location,
            COALESCE(NULLIF(TRIM(CAST(Bank AS STRING)), ''), '—') as Bank,
            Depth,
            Phase,
            System,
            approval_status
        FROM `{MASTER_VIEW}`
        WHERE Project LIKE CONCAT(@root_job_id, '%')
          {phase_sql}
          AND temperature >= -30.0 AND temperature <= 120.0
          AND UPPER(CAST(Project AS STRING)) NOT LIKE '%OFFICE%'
          AND UPPER(COALESCE(CAST(Location AS STRING), '')) NOT LIKE '%OFFICE%'
          AND UPPER(COALESCE(CAST(approval_status AS STRING), 'TRUE')) NOT IN ({exclusion_str})
        ORDER BY timestamp ASC
    """

    job_config = bigquery.QueryJobConfig(
        query_parameters=[bigquery.ScalarQueryParameter("root_job_id", "STRING", root_job_id)]
    )
    return client.query(query, job_config=job_config).to_dataframe()


def filter_bank_data_only(df):
    """Filters a project dataframe down to Brine Bank sensors only (excludes Temp Pipes & Ambient)."""
    if df.empty:
        return df

    clean_loc = df['Location'].fillna('').astype(str).str.strip().str.upper()
    clean_bank = df['Bank'].fillna('').astype(str).str.strip().str.upper()
    depth_num = pd.to_numeric(df['Depth'], errors='coerce')

    is_not_temp_pipe = depth_num.isna()
    is_not_ambient = ~clean_loc.str.contains('AMB', na=False) & ~clean_bank.str.contains('AMB', na=False)
    is_bank = (
        ~clean_bank.isin(['', '—', '-', 'NAN', 'NONE']) |
        clean_loc.str.startswith('S') |
        clean_loc.str.startswith('R') |
        clean_loc.str.contains('BANK', na=False)
    )

    return df[is_not_temp_pipe & is_not_ambient & is_bank].copy()


def build_project_closeout_excel(df, display_tz="UTC", unit_mode="Fahrenheit", resample_hourly=True, include_charts=True):
    """Builds a formatted multi-tab Excel workbook (1 tab per Temp Pipe & Brine Bank) with optional charts."""
    output = io.BytesIO()
    unit_label = "°C" if unit_mode == "Celsius" else "°F"

    work_df = df.copy()

    # 1. Convert Timezone & Temperature Units
    if work_df['timestamp'].dt.tz is None:
        work_df['timestamp'] = work_df['timestamp'].dt.tz_localize('UTC')
    work_df['timestamp'] = work_df['timestamp'].dt.tz_convert(display_tz)

    if unit_mode == "Celsius":
        work_df['temperature'] = ((work_df['temperature'] - 32.0) * 5.0 / 9.0).round(2)
    else:
        work_df['temperature'] = work_df['temperature'].round(2)

    # 2. Clean Locations & Build Column Labels
    work_df['Location'] = work_df['Location'].astype(str).str.strip()
    work_df['Bank'] = work_df['Bank'].fillna('').astype(str).str.strip()
    work_df['Depth_Num'] = pd.to_numeric(work_df['Depth'], errors='coerce')

    work_df = work_df[~work_df['Location'].str.upper().isin(['UNASSIGNED', 'NAN', 'NONE', ''])]
    work_df['Tab_Group'] = work_df['Location']

    def make_col_label(row):
        node = str(row['NodeNum']).strip()
        if pd.notnull(row['Depth_Num']):
            return f"{row['Depth_Num']:g}ft ({node})"
        elif row['Bank'] not in ['', '—', '-', 'nan', 'None']:
            return f"{row['Bank']} ({node})"
        return node

    work_df['Col_Label'] = work_df.apply(make_col_label, axis=1)
    all_tabs = sorted(work_df['Tab_Group'].unique(), key=natural_sort_key)

    with pd.ExcelWriter(output, engine='openpyxl') as writer:
        used_sheet_names = set()

        # TAB 1: PROJECT SUMMARY
        summary_rows = []
        for tab_name in all_tabs:
            sub = work_df[work_df['Tab_Group'] == tab_name]
            summary_rows.append({
                "Tab / Location": tab_name,
                "Sensors Count": sub['NodeNum'].nunique(),
                "First Reading": sub['timestamp'].min().strftime('%Y-%m-%d %H:%M'),
                "Last Reading": sub['timestamp'].max().strftime('%Y-%m-%d %H:%M'),
                f"Min Temp ({unit_label})": sub['temperature'].min(),
                f"Max Temp ({unit_label})": sub['temperature'].max(),
                f"Avg Temp ({unit_label})": round(sub['temperature'].mean(), 2),
                "Total Data Points": len(sub)
            })
        summary_sheet = sanitize_sheet_name("Project Summary", used_sheet_names)
        pd.DataFrame(summary_rows).to_excel(writer, sheet_name=summary_sheet, index=False)

        # INDIVIDUAL TABS: ONE PER TEMP PIPE / BANK
        for tab_name in all_tabs:
            tab_df = work_df[work_df['Tab_Group'] == tab_name].copy()
            if tab_df.empty:
                continue

            # Order columns by Depth first (Temp Pipes), then naturally (Banks)
            col_order_meta = tab_df[['Col_Label', 'Depth_Num']].drop_duplicates(subset=['Col_Label'])
            ordered_cols = [
                label for label, _ in sorted(
                    zip(col_order_meta['Col_Label'], col_order_meta['Depth_Num'].fillna(999999)),
                    key=lambda x: (x[1], natural_sort_key(x[0]))
                )
            ]

            if resample_hourly:
                tab_df['timestamp'] = tab_df['timestamp'].dt.tz_convert('UTC').dt.floor('1h').dt.tz_convert(display_tz)
                
            wide_df = tab_df.pivot_table(
                index='timestamp',
                columns='Col_Label',
                values='temperature',
                aggfunc='mean' if resample_hourly else 'first'
            ).reindex(columns=ordered_cols).round(1).reset_index()

            # Store as timezone-naive datetime so Excel treats it as a real date axis
            ts_col_name = f"Timestamp ({display_tz})"
            wide_df.rename(columns={'timestamp': ts_col_name}, inplace=True)
            wide_df[ts_col_name] = wide_df[ts_col_name].dt.tz_localize(None)

            sheet_title = sanitize_sheet_name(tab_name, used_sheet_names)
            wide_df.to_excel(writer, sheet_name=sheet_title, index=False)

        # STYLING & CHART GENERATION PASS
        header_fill = PatternFill(start_color="1F4E78", end_color="1F4E78", fill_type="solid")
        header_font = Font(color="FFFFFF", bold=True)

        for sheetname, ws in writer.sheets.items():
            ws.freeze_panes = "B2" if sheetname != summary_sheet else "A2"
            for col_idx, col in enumerate(ws.columns, 1):
                cell = ws.cell(row=1, column=col_idx)
                cell.fill = header_fill
                cell.font = header_font
                cell.alignment = Alignment(horizontal="center", vertical="center")

                # Format column A as readable Excel dates on data tabs
                if col_idx == 1 and sheetname != summary_sheet:
                    for c in col[1:]:
                        c.number_format = "mm/dd/yyyy hh:mm"
                    ws.column_dimensions[get_column_letter(col_idx)].width = 20
                else:
                    max_len = max((len(str(c.value or "")) for c in col[:200]), default=10)
                    ws.column_dimensions[get_column_letter(col_idx)].width = max(max_len + 4, 14)

            # Embed a native Excel Line Chart on every data tab
            if include_charts and sheetname != summary_sheet and ws.max_row > 1 and ws.max_column > 1:
                chart = LineChart()
                chart.title = f"{sheetname} - Time vs Temperature"
                chart.style = 10
                chart.y_axis.title = f"Temperature ({unit_label})"
                chart.x_axis.title = f"Timestamp ({display_tz})"
                chart.x_axis.number_format = "mm/dd/yy"
                chart.width = 24
                chart.height = 13

                data_ref = Reference(ws, min_col=2, min_row=1, max_col=ws.max_column, max_row=ws.max_row)
                cats_ref = Reference(ws, min_col=1, min_row=2, max_row=ws.max_row)
                chart.add_data(data_ref, titles_from_data=True)
                chart.set_categories(cats_ref)

                # Clean up line thickness so multi-sensor plots stay readable
                for s in chart.series:
                    s.graphicalProperties.line.width = 19050  # ~1.5 pt

                anchor_col = get_column_letter(ws.max_column + 2)
                ws.add_chart(chart, f"{anchor_col}2")

    output.seek(0)
    return output.getvalue()


# =============================================================================
# Page: Data Processing
# =============================================================================

def render_data_processing_page(selected_project):
    """
    Page Name: Data Processing
    Handles manual file ingestion, full-project & bank multi-tab Excel exports,
    and Theoretical Reference Curve Library.
    """
    st.header("⚙️ Data Processing & Reference Engine")

    client = get_bq_client()
    if client is None:
        st.error("Database connection unavailable.")
        return

    tab_upload, tab_export, tab_ref_library = st.tabs([
        "📄 Upload Telemetry",
        "📥 Export Report",
        "📈 Ref Curve Library"
    ])

    # --- TAB 1: UPLOAD LOGIC ---
    with tab_upload:
        st.subheader("📄 Manual File Ingestion")
        st.info("Supports: Lord SensorConnect (Wide), Lord SensorCloud (Long), and Native SensorPush formats.")

        u_files = st.file_uploader(
            "Select CSV or Excel files",
            type=['csv', 'xlsx', 'zip'],
            key="manual_upload_main",
            accept_multiple_files=True
        )

        if u_files:
            all_processed_dfs = []
            target_table = None

            for f in u_files:
                try:
                    df_raw = None
                    f_identifier = f.name
                    is_sensorconnect = False
                    skip_rows = 0

                    # 1. READ FILE INTO df_raw
                    if f.name.endswith('.zip'):
                        with zipfile.ZipFile(f, 'r') as z:
                            csv_name = [name for name in z.namelist() if name.endswith('.csv')][0]
                            with z.open(csv_name) as zf:
                                df_raw = pd.read_csv(zf, encoding='utf-8', dtype=str)
                                f_identifier = csv_name
                    elif f.name.endswith('.csv'):
                        f.seek(0)
                        for i, line in enumerate(f):
                            if b"DATA_START" in line:
                                is_sensorconnect, skip_rows = True, i + 1
                                break
                        f.seek(0)
                        df_raw = pd.read_csv(f, encoding='latin1', skiprows=skip_rows, dtype=str)
                    else:
                        df_raw = pd.read_excel(f, dtype=str)

                    # 2. PROCESS df_raw -> df_processed
                    if df_raw is not None and not df_raw.empty:
                        df_processed = pd.DataFrame()
                        actual_headers = list(df_raw.columns)
                        clean_headers = [str(h).strip().lower() for h in actual_headers]

                        if is_sensorconnect:
                            time_col = [h for h in actual_headers if 'time' in h.lower()][0]
                            value_vars = [h for h in actual_headers if h != time_col]
                            df_melted = df_raw.melt(id_vars=[time_col], value_vars=value_vars, var_name='NodeNum', value_name='temperature')
                            df_processed['timestamp'] = pd.to_datetime(df_melted[time_col], errors='coerce', utc=True)
                            df_processed['NodeNum'] = df_melted['NodeNum'].str.strip().str.replace(':', '-')
                            df_processed['temperature'] = pd.to_numeric(df_melted['temperature'], errors='coerce')
                            target_table = "raw_lord"

                        elif any(k in clean_headers for k in ['channel', 'node']) and any('time' in h for h in clean_headers):
                            time_h = actual_headers[next(i for i, h in enumerate(clean_headers) if 'time' in h)]
                            node_h = actual_headers[next(i for i, h in enumerate(clean_headers) if 'channel' in h or 'node' in h)]
                            temp_h = [h for h in actual_headers if 'temp' in h.lower()][0]
                            df_processed['timestamp'] = pd.to_datetime(df_raw[time_h], errors='coerce', utc=True)
                            df_processed['NodeNum'] = df_raw[node_h].str.strip().str.replace(':', '-')
                            df_processed['temperature'] = pd.to_numeric(df_raw[temp_h], errors='coerce')
                            target_table = "raw_lord"

                        else:  # Generic SensorPush or similar CSV
                            t_match = next((h for h in actual_headers if 'timestamp' in h.lower() or 'time' in h.lower()), None)
                            v_match = next((h for h in actual_headers if 'temp' in h.lower() or 'probe' in h.lower()), None)
                            if t_match and v_match:
                                df_processed['timestamp'] = pd.to_datetime(df_raw[t_match], errors='coerce', utc=True)
                                df_processed['temperature'] = pd.to_numeric(df_raw[v_match], errors='coerce')

                                raw_filename = f_identifier.split('/')[-1].replace('.csv', '').strip()
                                if '-starts-' in raw_filename:
                                    clean_node_num = raw_filename.split('-starts-')[0].strip()
                                else:
                                    clean_node_num = raw_filename

                                df_processed['NodeNum'] = clean_node_num
                                target_table = "raw_sensorpush"

                        if not df_processed.empty:
                            df_processed = df_processed.dropna(subset=['timestamp', 'temperature'])
                            all_processed_dfs.append(df_processed)

                            display_name = df_processed['NodeNum'].iloc[0] if 'NodeNum' in df_processed.columns else f_identifier
                            st.write(f"✅ {display_name}: {len(df_processed)} records.")

                except Exception as e:
                    st.error(f"❌ Error processing {f.name}: {e}")

            # 3. BATCH UPLOAD
            if all_processed_dfs and target_table:
                combined_df = pd.concat(all_processed_dfs, ignore_index=True)
                combined_df['temperature'] = combined_df['temperature'].round(1)

                if st.button(f"🚀 Commit {len(combined_df)} records to {target_table}"):
                    with st.spinner("Writing to BigQuery..."):
                        table_id = f"{PROJECT_ID}.{DATASET_ID}.{target_table}"
                        job_config = bigquery.LoadJobConfig(
                            schema=[
                                bigquery.SchemaField("timestamp", "TIMESTAMP"),
                                bigquery.SchemaField("NodeNum", "STRING"),
                                bigquery.SchemaField("temperature", "FLOAT"),
                            ],
                            write_disposition="WRITE_APPEND"
                        )
                        client.load_table_from_dataframe(combined_df[['timestamp', 'NodeNum', 'temperature']], table_id, job_config=job_config).result()
                        st.success("Batch Upload Complete!")
                        st.cache_data.clear()

    # --- TAB 2: FULL PROJECT & BANK EXCEL EXPORT ---
    with tab_export:
        st.subheader("📥 Project Closeout Data Export")
        if not selected_project or selected_project == "All Projects":
            st.warning("⚠️ Select a specific project in the sidebar (check 'Show Archived Projects' if the job is closed).")
        else:
            unit_mode = st.session_state.get("unit_mode", "Fahrenheit")
            display_tz = st.session_state.get("display_tz", "UTC")

            c1, c2, c3 = st.columns(3)
            resample_hourly = c1.checkbox(
                "Resample to Hourly Averages",
                value=True,
                help="Recommended for completed multi-month projects to keep file sizes fast and clean."
            )
            include_charts = c2.checkbox(
                "Include Charts in Excel",
                value=True,
                help="Embeds a native Excel line chart on each Temp Pipe and Brine Bank tab."
            )
            include_masked = c3.checkbox("Include Masked Data", value=False)

            # Clear old file buffer if user switches projects
            if st.session_state.get('ready_excel_project') != selected_project:
                st.session_state.pop('ready_excel_bytes', None)
                st.session_state.pop('ready_excel_name', None)

            col_bank, col_full = st.columns(2)
            export_bank_clicked = col_bank.button(
                "📥 Export Bank Info to Excel",
                use_container_width=True
            )
            export_full_clicked = col_full.button(
                "📥 Export Full Project Data to Excel",
                type="primary",
                use_container_width=True
            )

            if export_bank_clicked or export_full_clicked:
                export_type = "Bank" if export_bank_clicked else "Full"
                spinner_msg = (
                    f"Pulling brine bank data for {selected_project}..."
                    if export_type == "Bank"
                    else f"Pulling all-time data for {selected_project} and building Excel tabs..."
                )

                with st.spinner(spinner_msg):
                    full_df = fetch_full_project_data(
                        client=client,
                        project_id=selected_project,
                        include_masked=include_masked
                    )

                    if export_type == "Bank":
                        target_df = filter_bank_data_only(full_df)
                    else:
                        target_df = full_df

                    if target_df.empty:
                        st.warning(f"No {export_type.lower()} telemetry records found for this project.")
                    else:
                        excel_bytes = build_project_closeout_excel(
                            df=target_df,
                            display_tz=display_tz,
                            unit_mode=unit_mode,
                            resample_hourly=resample_hourly,
                            include_charts=include_charts
                        )

                        safe_proj_name = re.sub(r'[^A-Za-z0-9_-]+', '_', selected_project)
                        st.session_state['ready_excel_bytes'] = excel_bytes
                        st.session_state['ready_excel_name'] = f"{safe_proj_name}_{export_type}_Data_{datetime.now().strftime('%Y%m%d')}.xlsx"
                        st.session_state['ready_excel_project'] = selected_project

                        valid_locs = target_df[~target_df['Location'].astype(str).str.upper().isin(['UNASSIGNED', 'NAN', 'NONE', ''])]['Location'].nunique()
                        st.success(f"✅ {export_type} Excel file ready! Generated {valid_locs} tabs from {len(target_df):,} records.")

            if 'ready_excel_bytes' in st.session_state:
                st.download_button(
                    label=f"💾 Download {st.session_state['ready_excel_name']}",
                    data=st.session_state['ready_excel_bytes'],
                    file_name=st.session_state['ready_excel_name'],
                    mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                    use_container_width=True
                )

    # --- TAB 3: REFERENCE CURVE LIBRARY ---
    with tab_ref_library:
        st.subheader("📚 Theoretical Curve Library")
        st.write("Manage the target temperature curves used for visual goal-tracking on graphs.")

        with st.expander("🗑️ Library Management (Delete/Purge)", expanded=False):
            st.warning("Action is permanent. Purging will remove curves from all graphs.")

            try:
                lib_df = client.query(f"SELECT DISTINCT CurveID FROM `{PROJECT_ID}.{DATASET_ID}.reference_curves`").to_dataframe()
                if not lib_df.empty:
                    to_delete = st.selectbox("Select Curve to Remove", sorted(lib_df['CurveID'].tolist()), key="delete_curve_picker")
                    if st.button(f"🗑️ Delete {to_delete}", type="secondary", key="delete_single_curve_btn"):
                        client.query(f"DELETE FROM `{PROJECT_ID}.{DATASET_ID}.reference_curves` WHERE CurveID='{to_delete}'").result()
                        st.success(f"Removed {to_delete} from library.")
                        st.cache_data.clear()
                        time.sleep(0.5)
                        st.rerun()
                else:
                    st.info("No curves available to delete.")
            except Exception:
                st.info("Reference table is empty or not yet initialized.")

            st.divider()

            st.error("Danger: This wipes the entire reference database.")
            confirm_purge = st.checkbox("I confirm I want to DELETE ALL curves in the library.", key="confirm_purge_check")
            if st.button("🧨 PURGE ENTIRE LIBRARY", type="primary", disabled=not confirm_purge, key="nuclear_purge_btn"):
                try:
                    client.query(f"TRUNCATE TABLE `{PROJECT_ID}.{DATASET_ID}.reference_curves`").result()
                    st.success("Library has been completely purged.")
                    st.cache_data.clear()
                    time.sleep(1)
                    st.rerun()
                except Exception as e:
                    st.error(f"Purge failed: {e}")

        st.divider()

        st.write("### 📤 Upload New Curves")
        st.caption("Expected Format: CSV files (e.g., `2527-TP1.csv`). Data should start on Row 3. Col 1: Day, Col 2: Temp.")

        u_files = st.file_uploader(
            "Select CSV Files",
            type="csv",
            accept_multiple_files=True,
            key="ref_uploader_v6"
        )

        if u_files:
            if st.button("💾 Commit Files to BigQuery", key="commit_ref_btn_final", use_container_width=True):
                progress_bar = st.progress(0)
                table_ref = f"{PROJECT_ID}.{DATASET_ID}.reference_curves"

                for idx, f in enumerate(u_files):
                    try:
                        curve_id = f.name.replace(".csv", "")

                        f.seek(0)
                        try:
                            ref_df = pd.read_csv(f, skiprows=2, names=['Day', 'Temp'], encoding='utf-8')
                        except UnicodeDecodeError:
                            f.seek(0)
                            ref_df = pd.read_csv(f, skiprows=2, names=['Day', 'Temp'], encoding='latin-1')

                        ref_df['Day'] = pd.to_numeric(ref_df['Day'], errors='coerce')
                        ref_df['Temp'] = pd.to_numeric(ref_df['Temp'], errors='coerce')
                        ref_df = ref_df.dropna(subset=['Day', 'Temp'])

                        if ref_df.empty:
                            st.error(f"❌ {f.name} contained no valid numeric data.")
                            continue

                        ref_df['CurveID'] = curve_id

                        client.query(f"DELETE FROM `{table_ref}` WHERE CurveID='{curve_id}'").result()

                        job_config = bigquery.LoadJobConfig(
                            schema=[
                                bigquery.SchemaField("Day", "INTEGER"),
                                bigquery.SchemaField("Temp", "FLOAT"),
                                bigquery.SchemaField("CurveID", "STRING"),
                            ],
                            write_disposition="WRITE_APPEND"
                        )

                        client.load_table_from_dataframe(ref_df, table_ref, job_config=job_config).result()
                        st.toast(f"Success: {curve_id}", icon="✅")

                    except Exception as e:
                        st.error(f"❌ Error processing {f.name}: {e}")

                    progress_bar.progress((idx + 1) / len(u_files))

                st.success("Library Processing Complete.")
                st.cache_data.clear()
                time.sleep(1)
                st.rerun()

        st.divider()
        st.write("### 📂 Current Library Inventory")
        try:
            inventory_df = client.query(
                f"SELECT CurveID, COUNT(*) as Data_Points, MIN(Day) as Start_Day, MAX(Day) as End_Day "
                f"FROM `{PROJECT_ID}.{DATASET_ID}.reference_curves` "
                f"GROUP BY CurveID ORDER BY CurveID"
            ).to_dataframe()

            if not inventory_df.empty:
                st.dataframe(inventory_df, use_container_width=True, hide_index=True)
            else:
                st.info("The library table is currently empty.")
        except Exception:
            st.warning("⚠️ Reference table (`reference_curves`) not found in BigQuery.")
