import streamlit as st
import threading
import time
import queue

# ── Page config ──────────────────────────────────────────────────────────────
st.set_page_config(
    page_title="Producer-Consumer | Unit III",
    page_icon="⚙️",
    layout="wide"
)

# ── Custom CSS ────────────────────────────────────────────────────────────────
st.markdown("""
<style>
@import url('https://fonts.googleapis.com/css2?family=JetBrains+Mono:wght@400;700&family=Syne:wght@800&display=swap');

html, body, [class*="css"] {
    font-family: 'JetBrains Mono', monospace;
    background-color: #0a0a0f;
    color: #e2e8f0;
}
.stApp { background-color: #0a0a0f; }

h1, h2, h3 { font-family: 'Syne', sans-serif !important; }

/* Cards */
.card {
    background: #0f0f1a;
    border: 1px solid #1e1e2e;
    border-radius: 12px;
    padding: 18px 20px;
    margin-bottom: 14px;
}
.card-green  { border-color: #4ade8066; background: #0f1a0f; }
.card-cyan   { border-color: #22d3ee66; background: #0c1a1f; }
.card-orange { border-color: #f9731666; background: #1a0d05; }
.card-purple { border-color: #a78bfa66; background: #0f0a1e; }

/* Thread state badges */
.badge {
    display: inline-block;
    padding: 3px 10px;
    border-radius: 4px;
    font-size: 11px;
    font-weight: 700;
    letter-spacing: 1px;
}
.badge-run     { background: #14532d; color: #4ade80; }
.badge-wait    { background: #7c2d12; color: #f97316; }
.badge-sleep   { background: #1e293b; color: #475569; }
.badge-done    { background: #1e3a5f; color: #60a5fa; }

/* Method tags */
.method { font-weight: 700; font-size: 13px; }
.m-wait       { color: #f97316; }
.m-notify     { color: #22d3ee; }
.m-notifyall  { color: #a78bfa; }
.m-sync       { color: #4ade80; }

/* Console */
.console {
    background: #080810;
    border: 1px solid #1e1e2e;
    border-radius: 10px;
    padding: 14px;
    font-size: 12px;
    line-height: 1.9;
    height: 260px;
    overflow-y: auto;
}
.log-p  { color: #4ade80; }
.log-c  { color: #22d3ee; }
.log-w  { color: #f97316; }
.log-sys { color: #475569; }

/* Buffer box */
.buffer-box {
    background: #0c0c14;
    border: 3px solid #1e293b;
    border-radius: 14px;
    padding: 20px;
    text-align: center;
    transition: all 0.3s;
    min-height: 110px;
}
.buffer-full {
    border-color: #4ade80;
    background: #0d2b1a;
    box-shadow: 0 0 24px rgba(74,222,128,0.25);
}

/* Code block override */
pre {
    background: #0a0a14 !important;
    border: 1px solid #1e1e2e !important;
    border-radius: 10px !important;
    font-size: 12.5px !important;
    font-family: 'JetBrains Mono', monospace !important;
}

/* Divider */
hr { border-color: #1e1e2e; }

/* Step info box */
.step-box {
    background: #0f0f1a;
    border: 1px solid #1e1e2e;
    border-radius: 8px;
    padding: 12px 16px;
    font-size: 13px;
}
</style>
""", unsafe_allow_html=True)


# ── Simulation Steps ──────────────────────────────────────────────────────────
STEPS = [
    {"actor": "Producer", "state": "RUNNING",  "full": False, "item": None, "msg": "Producer acquires lock on SharedBuffer",              "method": "synchronized"},
    {"actor": "Producer", "state": "RUNNING",  "full": False, "item": None, "msg": "Buffer is empty → condition met, producing item #1",  "method": None},
    {"actor": "Producer", "state": "RUNNING",  "full": True,  "item": 1,    "msg": "Produced item #1 → buffer now FULL",                  "method": None},
    {"actor": "Producer", "state": "RUNNING",  "full": True,  "item": 1,    "msg": "Calls notify() → wakes Consumer thread",              "method": "notify()"},
    {"actor": "Producer", "state": "WAITING",  "full": True,  "item": 1,    "msg": "Buffer still full → Producer calls wait()",           "method": "wait()"},
    {"actor": "Consumer", "state": "RUNNING",  "full": True,  "item": 1,    "msg": "Consumer awakened, acquires lock → buffer has data",  "method": "synchronized"},
    {"actor": "Consumer", "state": "RUNNING",  "full": False, "item": None, "msg": "Consumed item #1 → buffer now EMPTY",                 "method": None},
    {"actor": "Consumer", "state": "RUNNING",  "full": False, "item": None, "msg": "Calls notify() → wakes Producer thread",             "method": "notify()"},
    {"actor": "Consumer", "state": "WAITING",  "full": False, "item": None, "msg": "Buffer empty → Consumer calls wait()",               "method": "wait()"},
    {"actor": "Producer", "state": "RUNNING",  "full": False, "item": None, "msg": "Producer awakened again — cycle repeats ↺",          "method": None},
]

METHOD_COLOR = {
    "wait()":      "#f97316",
    "notify()":    "#22d3ee",
    "notifyAll()": "#a78bfa",
    "synchronized":"#4ade80",
}

JAVA_CODE = {
    "SharedBuffer.java": '''\
public class SharedBuffer {
    private int data;
    private boolean hasData = false;

    public synchronized void produce(int value)
            throws InterruptedException {
        while (hasData) {
            System.out.println("Buffer full - Producer waiting...");
            wait();        // releases lock, suspends thread
        }
        this.data = value;
        this.hasData = true;
        System.out.println("Produced: " + value);
        notify();          // wake one waiting Consumer
    }

    public synchronized int consume()
            throws InterruptedException {
        while (!hasData) {
            System.out.println("Buffer empty - Consumer waiting...");
            wait();        // releases lock, suspends thread
        }
        int value = this.data;
        this.hasData = false;
        System.out.println("Consumed: " + value);
        notify();          // wake one waiting Producer
        return value;
    }
}''',
    "Producer.java": '''\
public class Producer implements Runnable {
    private SharedBuffer buffer;

    public Producer(SharedBuffer buffer) {
        this.buffer = buffer;
    }

    @Override
    public void run() {
        int item = 1;
        try {
            while (item <= 5) {
                buffer.produce(item);
                item++;
                Thread.sleep(500);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}''',
    "Consumer.java": '''\
public class Consumer implements Runnable {
    private SharedBuffer buffer;

    public Consumer(SharedBuffer buffer) {
        this.buffer = buffer;
    }

    @Override
    public void run() {
        try {
            for (int i = 0; i < 5; i++) {
                int item = buffer.consume();
                Thread.sleep(800);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}''',
    "Main.java": '''\
public class Main {
    public static void main(String[] args)
            throws InterruptedException {

        SharedBuffer buffer = new SharedBuffer();

        Thread p1 = new Thread(new Producer(buffer));
        Thread c1 = new Thread(new Consumer(buffer));

        p1.start();
        c1.start();

        p1.join();
        c1.join();

        // For multiple threads: use notifyAll()
        // instead of notify() to wake ALL waiters
    }
}''',
}


# ── Session State ─────────────────────────────────────────────────────────────
if "step" not in st.session_state:
    st.session_state.step = 0
if "log" not in st.session_state:
    st.session_state.log = []
if "auto" not in st.session_state:
    st.session_state.auto = False

# ── Live Java Simulation (real threads) ──────────────────────────────────────
if "live_log" not in st.session_state:
    st.session_state.live_log = []
if "live_running" not in st.session_state:
    st.session_state.live_running = False


def run_live_simulation():
    """Actual Python simulation of Producer-Consumer with threading + queue."""
    buf_queue = queue.Queue(maxsize=1)
    log = []

    def producer():
        for i in range(1, 6):
            buf_queue.put(i)           # blocks if full (like wait())
            log.append(f"[Producer] Produced: {i}")
            time.sleep(0.5)

    def consumer():
        for _ in range(5):
            item = buf_queue.get()     # blocks if empty (like wait())
            log.append(f"[Consumer] Consumed: {item}")
            time.sleep(0.8)

    t1 = threading.Thread(target=producer)
    t2 = threading.Thread(target=consumer)
    t1.start(); t2.start()
    t1.join();  t2.join()
    return log


# ── Header ────────────────────────────────────────────────────────────────────
st.markdown("""
<div style="border-bottom:1px solid #1e1e2e; padding-bottom:18px; margin-bottom:24px;">
  <div style="display:flex; align-items:center; gap:10px; margin-bottom:6px;">
    <div style="width:9px;height:9px;border-radius:50%;background:#4ade80;box-shadow:0 0 10px #4ade80;"></div>
    <span style="font-size:11px;color:#4ade80;letter-spacing:3px;text-transform:uppercase;">Unit III · Java Multithreading</span>
  </div>
  <h1 style="font-family:'Syne',sans-serif;font-size:32px;font-weight:800;
      background:linear-gradient(135deg,#fff 40%,#4ade80);
      -webkit-background-clip:text;-webkit-text-fill-color:transparent;margin:0;">
    Producer–Consumer Problem
  </h1>
  <p style="color:#64748b;font-size:13px;margin-top:6px;">
    Thread communication via
    <span class="method m-wait">wait()</span>,
    <span class="method m-notify">notify()</span> &amp;
    <span class="method m-notifyall">notifyAll()</span>
  </p>
</div>
""", unsafe_allow_html=True)

# ── Concept Cards ─────────────────────────────────────────────────────────────
st.markdown("### 📖 Key Concepts")
c1, c2, c3, c4 = st.columns(4)
concepts = [
    ("wait()",       "#f97316", "card-orange", "Releases lock & suspends thread. Enters WAITING state until notified."),
    ("notify()",     "#22d3ee", "card-cyan",   "Wakes ONE arbitrary waiting thread. Lock not released immediately."),
    ("notifyAll()",  "#a78bfa", "card-purple", "Wakes ALL waiting threads. Use when multiple producers/consumers exist."),
    ("synchronized", "#4ade80", "card-green",  "Acquires intrinsic lock. Only one thread can hold it at a time."),
]
for col, (key, color, cls, desc) in zip([c1, c2, c3, c4], concepts):
    with col:
        st.markdown(f"""
        <div class="card {cls}">
          <div style="color:{color};font-weight:700;font-size:13px;margin-bottom:6px;">{key}</div>
          <div style="color:#94a3b8;font-size:11px;line-height:1.6;">{desc}</div>
        </div>
        """, unsafe_allow_html=True)

st.markdown("<hr>", unsafe_allow_html=True)

# ── Step-by-Step Simulation ───────────────────────────────────────────────────
st.markdown("### ⚡ Step-by-Step Simulation")

curr = STEPS[st.session_state.step]

# Controls
ctrl1, ctrl2, ctrl3, ctrl4, ctrl5 = st.columns([1,1,1,1,3])
with ctrl1:
    if st.button("▶ Next Step", use_container_width=True):
        old = st.session_state.step
        st.session_state.step = (old + 1) % len(STEPS)
        s = STEPS[st.session_state.step]
        st.session_state.log.append({
            "actor": s["actor"], "msg": s["msg"], "method": s["method"]
        })
        st.rerun()
with ctrl2:
    if st.button("↺ Reset", use_container_width=True):
        st.session_state.step = 0
        st.session_state.log = []
        st.rerun()
with ctrl3:
    if st.button("⏭ Auto Run", use_container_width=True):
        st.session_state.log = []
        for i in range(len(STEPS)):
            st.session_state.step = i
            s = STEPS[i]
            st.session_state.log.append({
                "actor": s["actor"], "msg": s["msg"], "method": s["method"]
            })
        st.rerun()

# Progress bar
st.progress((st.session_state.step + 1) / len(STEPS),
            text=f"Step {st.session_state.step + 1} / {len(STEPS)}")

# Thread + Buffer display
left, mid, right = st.columns([5, 3, 5])

def thread_card(actor, color, cls, code_hint):
    is_active = curr["actor"] == actor
    state = curr["state"] if is_active else "SLEEPING"
    badge_cls = "badge-wait" if (is_active and state == "WAITING") else \
                "badge-run"  if is_active else "badge-sleep"
    method_html = ""
    if is_active and curr["method"]:
        mc = METHOD_COLOR.get(curr["method"], "#fff")
        method_html = f'<div style="margin-top:8px;background:{mc}18;border:1px solid {mc}44;border-radius:6px;padding:6px 10px;color:{mc};font-weight:700;font-size:13px;">{curr["method"]}</div>'
    border = f"{color}88" if is_active else "#1e1e2e"
    bg     = "#0f1a0f" if (is_active and color == "#4ade80") else \
             "#0c1a1f" if (is_active and color == "#22d3ee") else "#0c0c14"
    glow   = f"box-shadow:0 0 20px {color}33;" if is_active else ""
    return f"""
    <div style="background:{bg};border:2px solid {border};border-radius:12px;padding:16px;{glow}">
      <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:8px;">
        <span style="color:{color};font-weight:700;font-size:13px;">{'🔧' if actor=='Producer' else '🍽'} {actor}</span>
        <span class="badge {badge_cls}">{state}</span>
      </div>
      <div style="font-size:11px;color:#475569;margin-bottom:6px;">Thread {actor[:1].lower()}1</div>
      {method_html}
      <div style="margin-top:10px;font-size:11px;color:#64748b;line-height:1.7;">{code_hint}</div>
    </div>"""

with left:
    st.markdown(thread_card(
        "Producer", "#4ade80", "card-green",
        "<code style='color:#4ade80'>produce()</code> → synchronized<br>If full → <span style='color:#f97316'>wait()</span><br>Else → produce + <span style='color:#22d3ee'>notify()</span>"
    ), unsafe_allow_html=True)

with mid:
    buf_cls = "buffer-full" if curr["full"] else ""
    item_html = f'<div style="font-size:28px;">📦</div><div style="color:#4ade80;font-size:12px;">item #{curr["item"]}</div>' \
                if curr["full"] else '<div style="color:#334155;font-size:12px;margin-top:8px;">EMPTY<br>—</div>'
    status_color = "#4ade80" if curr["full"] else "#475569"
    status_bg    = "#14532d" if curr["full"] else "#1e293b"
    st.markdown(f"""
    <div style="text-align:center;">
      <div style="font-size:10px;color:#475569;letter-spacing:2px;text-transform:uppercase;margin-bottom:8px;">Shared Buffer</div>
      <div class="buffer-box {buf_cls}">{item_html}</div>
      <div style="margin-top:8px;display:inline-block;padding:3px 10px;border-radius:4px;background:{status_bg};color:{status_color};font-size:11px;font-weight:700;">
        {'FULL' if curr['full'] else 'EMPTY'}
      </div>
      <div style="font-size:10px;color:#334155;margin-top:4px;">capacity = 1</div>
    </div>
    """, unsafe_allow_html=True)

with right:
    st.markdown(thread_card(
        "Consumer", "#22d3ee", "card-cyan",
        "<code style='color:#22d3ee'>consume()</code> → synchronized<br>If empty → <span style='color:#f97316'>wait()</span><br>Else → consume + <span style='color:#22d3ee'>notify()</span>"
    ), unsafe_allow_html=True)

# Step message
mc = METHOD_COLOR.get(curr["method"], "#94a3b8") if curr["method"] else "#94a3b8"
method_tag = f' &nbsp;<span style="color:{mc};font-weight:700;">→ {curr["method"]}</span>' if curr["method"] else ""
st.markdown(f"""
<div class="step-box" style="margin-top:12px;">
  <span style="font-size:10px;color:#475569;">Step {st.session_state.step+1}/{len(STEPS)}</span><br>
  <span style="color:#e2e8f0;">{curr["msg"]}</span>{method_tag}
</div>
""", unsafe_allow_html=True)

# Console log
st.markdown("<br>", unsafe_allow_html=True)
log_html = ""
for entry in st.session_state.log[-20:]:
    ac = entry["actor"]
    color_cls = "log-p" if ac == "Producer" else "log-c"
    mc2 = f'<span style="color:{METHOD_COLOR.get(entry["method"],"#fff")};font-weight:700;"> {entry["method"]}</span>' \
          if entry["method"] else ""
    log_html += f'<div><span class="{color_cls}" style="font-weight:700;width:75px;display:inline-block;">[{ac}]</span> <span style="color:#94a3b8;">{entry["msg"]}</span>{mc2}</div>'

if not log_html:
    log_html = '<span style="color:#334155;">Press "Next Step" to begin...</span>'

st.markdown(f"""
<div style="margin-bottom:6px;font-weight:700;font-size:13px;color:#fff;">🖥 Console Output</div>
<div class="console">{log_html}</div>
""", unsafe_allow_html=True)

st.markdown("<hr>", unsafe_allow_html=True)

# ── Live Python Simulation ────────────────────────────────────────────────────
st.markdown("### 🐍 Live Python Simulation (Real Threads)")
st.markdown('<div style="color:#64748b;font-size:12px;margin-bottom:10px;">Runs actual Python threads with queue.Queue (equivalent to Java\'s SharedBuffer)</div>', unsafe_allow_html=True)

if st.button("▶ Run Live Simulation", use_container_width=False):
    with st.spinner("Running threads..."):
        result = run_live_simulation()
        st.session_state.live_log = result

if st.session_state.live_log:
    live_html = ""
    for line in st.session_state.live_log:
        cls = "log-p" if "Producer" in line else "log-c"
        live_html += f'<div><span class="{cls}" style="font-weight:700;">{line}</span></div>'
    st.markdown(f'<div class="console">{live_html}</div>', unsafe_allow_html=True)

st.markdown("<hr>", unsafe_allow_html=True)

# ── Java Code Viewer ──────────────────────────────────────────────────────────
st.markdown("### 📄 Java Source Code")
tab_names = list(JAVA_CODE.keys())
tabs = st.tabs(tab_names)
for tab, name in zip(tabs, tab_names):
    with tab:
        st.code(JAVA_CODE[name], language="java")

st.markdown("<hr>", unsafe_allow_html=True)

# ── notify vs notifyAll ───────────────────────────────────────────────────────
st.markdown("### 📢 notify() vs notifyAll()")
n1, n2 = st.columns(2)
with n1:
    st.markdown("""
    <div class="card card-cyan">
      <div style="color:#22d3ee;font-weight:700;font-size:13px;margin-bottom:8px;">notify()</div>
      <div style="color:#94a3b8;font-size:12px;line-height:1.7;">
        Wakes <strong style="color:#fff;">one</strong> arbitrary waiting thread.<br>
        ✅ Safe when only 1 producer + 1 consumer.<br>
        ⚠ Risk of missed signals with multiple threads.
      </div>
    </div>
    """, unsafe_allow_html=True)
with n2:
    st.markdown("""
    <div class="card card-purple">
      <div style="color:#a78bfa;font-weight:700;font-size:13px;margin-bottom:8px;">notifyAll()</div>
      <div style="color:#94a3b8;font-size:12px;line-height:1.7;">
        Wakes <strong style="color:#fff;">all</strong> waiting threads.<br>
        ✅ Required for multiple producers/consumers.<br>
        ✅ Safer — avoids missed-signal deadlocks.
      </div>
    </div>
    """, unsafe_allow_html=True)

st.markdown("""
<div class="card card-orange" style="margin-top:4px;">
  <span style="color:#f97316;font-weight:700;">⚠ Important:</span>
  <span style="color:#94a3b8;font-size:12px;"> Always use <code style="color:#fbbf24;">while</code> (not <code style="color:#f87171;">if</code>) before <code style="color:#f97316;">wait()</code> — guards against spurious wakeups.</span>
</div>
""", unsafe_allow_html=True)

# ── Footer ────────────────────────────────────────────────────────────────────
st.markdown("""
<div style="text-align:center;margin-top:30px;padding-top:16px;border-top:1px solid #1e1e2e;
     color:#1e293b;font-size:10px;">
  Unit III · Java Multithreading · Producer–Consumer · wait() notify() notifyAll()
</div>
""", unsafe_allow_html=True)
