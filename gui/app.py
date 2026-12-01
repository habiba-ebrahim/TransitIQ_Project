"""TransitIQ GUI (Streamlit). Talks only to the FastAPI service."""
import requests
import streamlit as st

CITIES = {1: "Dubai", 2: "Cairo", 3: "France", 4: "Hong Kong", 5: "Brazil"}

st.set_page_config(page_title="TransitIQ", page_icon=":bus:", layout="wide")

# ---------------------------------------------------------------- sidebar
with st.sidebar:
    st.title("TransitIQ")
    st.caption("Streaming control panel")
    api_url = st.text_input("API URL", "http://localhost:8000").rstrip("/")
    city_id = st.selectbox("City", list(CITIES), index=1, format_func=lambda c: f"{c} - {CITIES[c]}")
    st.divider()
    st.caption("Topic: transit.trip_updates")


def call(method, path, timeout=10, **kwargs):
    """Returns (status_code, json). status_code is None when the API is unreachable."""
    try:
        r = requests.request(method, api_url + path, timeout=timeout, **kwargs)
        try:
            data = r.json()
        except ValueError:
            data = {"detail": r.text}
        return r.status_code, data
    except requests.RequestException as exc:
        return None, {"detail": f"API not reachable: {exc}"}


def fmt_time(seconds):
    if seconds is None:
        return "-"
    h, rem = divmod(int(seconds), 3600)
    return f"{h:02d}:{rem // 60:02d}:{rem % 60:02d}"


def error_text(data):
    detail = data.get("detail", data)
    if isinstance(detail, list):                       # FastAPI validation errors
        return "; ".join(f"{'.'.join(str(x) for x in d.get('loc', [])[1:])}: {d.get('msg')}" for d in detail)
    return str(detail)


def badge(ok, text_ok="OK", text_bad="DOWN"):
    return f":green[{text_ok}]" if ok else f":red[{text_bad}]"


@st.cache_data(ttl=60, show_spinner=False)
def fetch_stops(url, city, trip_id):
    try:
        r = requests.get(f"{url}/api/lookup/stops", params={"city_id": city, "trip_id": trip_id}, timeout=20)
        return r.status_code, r.json()
    except requests.RequestException as exc:
        return None, {"detail": str(exc)}


tab_overview, tab_manual, tab_sim = st.tabs(["Overview", "Manual Event Publisher", "Simulation Controller"])


# ---------------------------------------------------------------- overview
@st.fragment(run_every=3)
def overview():
    code, health = call("GET", "/api/health", timeout=8)
    _, stats = call("GET", "/api/stats")
    _, sim = call("GET", "/api/simulator/status")

    api_ok = code == 200
    kafka_ok = api_ok and health.get("kafka", {}).get("status") == "ok"
    topic_ok = kafka_ok and health["kafka"].get("topic_exists")
    sql_ok = api_ok and health.get("sql", {}).get("status") == "ok"

    c1, c2, c3, c4 = st.columns(4)
    c1.markdown(f"**API**  \n{badge(api_ok)}")
    c2.markdown(f"**Kafka**  \n{badge(kafka_ok)}" + ("" if topic_ok or not kafka_ok else "  \n:orange[topic missing]"))
    c3.markdown(f"**SQL Server**  \n{badge(sql_ok)}")
    c4.markdown(f"**Simulator**  \n{sim.get('state', 'unknown') if api_ok else 'n/a'}")

    st.divider()
    m1, m2, m3, m4 = st.columns(4)
    m1.metric("Selected city", f"{city_id} - {CITIES[city_id]}")
    m2.metric("Manual events published", stats.get("manual_published", 0) if api_ok else "-")
    m3.metric("Simulator events sent", sim.get("events_sent", 0) if api_ok else "-")
    m4.metric("Simulator duplicates sent", sim.get("duplicates", 0) if api_ok else "-")

    st.subheader("Last manual event")
    if api_ok and stats.get("last_event"):
        st.json(stats["last_event"])
    else:
        st.caption("No manual event published since the API started.")

    if not api_ok:
        st.error(error_text(health))
    elif health.get("kafka", {}).get("status") != "ok":
        st.warning("Kafka is not reachable. Start it with: docker compose up -d (folder streaming/).")


with tab_overview:
    overview()

# ---------------------------------------------------------------- manual publisher
with tab_manual:
    st.subheader("Publish one trip update")
    st.caption("Goes through the same Kafka topic as the simulator. The consumer loads it into SQL Server.")

    mode = st.radio("How do you want to enter the trip and stop?", ["Pick from the schedule", "Type the IDs"],
                    horizontal=True)

    trip_id, stop_id, seq, sched = "", "", 1, 0

    if mode == "Pick from the schedule":
        col_q, col_btn = st.columns([4, 1])
        q = col_q.text_input("Search (route name, headsign or trip id). Leave empty for a random sample.", key="q")
        if col_btn.button("Load trips", use_container_width=True):
            code, data = call("GET", "/api/lookup/trips", timeout=30,
                              params={"city_id": city_id, "limit": 25, **({"q": q} if q else {})})
            if code == 200:
                st.session_state["trips"] = data["trips"]
                st.session_state["trips_city"] = city_id
            else:
                st.error(error_text(data))

        trips = st.session_state.get("trips", []) if st.session_state.get("trips_city") == city_id else []
        if not trips:
            st.info("Click 'Load trips' to get real trips for the selected city.")
        else:
            labels = {t["global_trip_id"]:
                      f"{t['route_short_name'] or '-'} | {t['trip_headsign'] or '-'} | {t['global_trip_id']}"
                      for t in trips}
            trip_id = st.selectbox("Trip", list(labels), format_func=labels.get)
            code, data = fetch_stops(api_url, city_id, trip_id)
            stops = data.get("stops", []) if code == 200 else []
            if code != 200:
                st.error(error_text(data))
            elif not stops:
                st.warning("This trip has no stop times in the warehouse.")
            else:
                by_seq = {s["stop_sequence"]: s for s in stops}
                pick = st.selectbox("Stop", list(by_seq), format_func=lambda k:
                                    f"{k}. {by_seq[k]['stop_name'] or '-'} ({fmt_time(by_seq[k]['scheduled_arrival_seconds'])})")
                s = by_seq[pick]
                stop_id, seq, sched = s["global_stop_id"], int(pick), int(s["scheduled_arrival_seconds"] or 0)
    else:
        a, b = st.columns(2)
        trip_id = a.text_input("Global Trip ID", placeholder="Egypt_...")
        stop_id = b.text_input("Global Stop ID", placeholder="Egypt_...")
        c, d = st.columns(2)
        seq = c.number_input("Stop sequence", min_value=0, value=1, step=1)
        sched = d.number_input("Scheduled arrival (seconds after midnight)", min_value=0, value=28800, step=60)

    st.markdown("**Event details**")
    e1, e2, e3 = st.columns(3)
    relationship = e1.selectbox("Schedule relationship", ["SCHEDULED", "SKIPPED"])
    delay = e2.number_input("Delay (seconds)", min_value=-3600, max_value=36000, value=120, step=30,
                            disabled=relationship == "SKIPPED")
    skip_check = e3.checkbox("Skip ID check", value=False,
                             help="By default the API checks that the trip and stop exist in the warehouse.")

    payload = {
        "city_id": city_id,
        "global_trip_id": trip_id,
        "global_stop_id": stop_id,
        "stop_sequence": int(seq),
        "scheduled_arrival_seconds": int(sched),
        "delay_seconds": None if relationship == "SKIPPED" else int(delay),
        "schedule_relationship": relationship,
        "skip_id_check": skip_check,
    }
    with st.expander("Request preview", expanded=False):
        st.json(payload)

    if st.button("Publish Event", type="primary", disabled=not (trip_id and stop_id)):
        code, data = call("POST", "/api/trip-updates", json=payload, timeout=20)
        if code == 201:
            st.success(f"Published. partition {data['partition']}, offset {data['offset']}")
            st.json(data)
        else:
            st.error(error_text(data))

# ---------------------------------------------------------------- simulation controller
with tab_sim:
    st.subheader("Simulation controller")
    st.caption("Starts streaming/producer.py as a background process on the API machine.")

    with st.form("sim_form"):
        a, b, c = st.columns(3)
        s_city = a.selectbox("City", list(CITIES), index=list(CITIES).index(city_id),
                             format_func=lambda x: f"{x} - {CITIES[x]}")
        s_trips = b.number_input("Number of trips", 2, 5000, 300, step=50)
        s_active = c.number_input("Active vehicles", 1, 500, 40, step=5)
        d, e, f, g = st.columns(4)
        s_rate = d.number_input("Events per second", 0.1, 500.0, 20.0, step=5.0)
        s_dup = e.number_input("Duplicate rate", 0.0, 1.0, 0.02, step=0.01, format="%.2f")
        s_late = f.number_input("Late arrival rate", 0.0, 1.0, 0.03, step=0.01, format="%.2f")
        s_max = g.number_input("Maximum events (0 = unlimited)", 0, 10_000_000, 1000, step=500)
        b1, b2 = st.columns(2)
        start = b1.form_submit_button("Start Simulation", type="primary", use_container_width=True)
        stop = b2.form_submit_button("Stop Simulation", use_container_width=True)

    if start:
        code, data = call("POST", "/api/simulator/start", timeout=20, json={
            "city_id": s_city, "trips": int(s_trips), "active": int(s_active), "rate": float(s_rate),
            "dup_rate": float(s_dup), "late_rate": float(s_late), "max_events": int(s_max)})
        if code == 200:
            st.success("Simulator started.")
        else:
            st.error(error_text(data))
    if stop:
        code, data = call("POST", "/api/simulator/stop", timeout=30)
        if code == 200:
            st.success("Simulator stopped.")
        else:
            st.error(error_text(data))

    @st.fragment(run_every=3)
    def sim_status():
        code, sim = call("GET", "/api/simulator/status")
        if code != 200:
            st.error(error_text(sim))
            return
        st.markdown(f"**State:** `{sim['state']}`   |   **PID:** {sim['pid'] or '-'}   |   **Started:** {sim['started_at'] or '-'}")
        k1, k2, k3 = st.columns(3)
        k1.metric("Events sent", sim["events_sent"])
        k2.metric("Duplicates sent", sim["duplicates"])
        k3.metric("Delivery errors", sim["delivery_errors"])
        if sim["state"] == "starting":
            st.info("Loading the schedule from SQL Server. This can take a few seconds.")
        if sim["state"] == "failed":
            st.error(f"The simulator exited with code {sim['exit_code']}. See the log below.")
        st.code("\n".join(sim["log_tail"]) or "(no log yet)", language="text")

    sim_status()