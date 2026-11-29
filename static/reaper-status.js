/**
 * <reaper-status>: overlay shown when REAPER can't be used, shared by every
 * view (stage monitor, mixer, tracks).
 *
 * Usage:
 *   <script src="/reaper-status.js"></script>
 *   <reaper-status></reaper-status>             covers its nearest positioned ancestor
 *   <reaper-status fullscreen></reaper-status>  covers the whole viewport
 *
 *   document.querySelector("reaper-status").track(new EventSource("/events"));
 *
 * `track()` follows the `reaper` field of `/events` payloads
 * ("offline" | "no_project" | "ready") and shows "Connection lost" while the
 * bridge itself is unreachable. The overlay hides itself when REAPER is ready.
 * The current state is reflected in the `status` attribute.
 */
(() => {
    const MESSAGES = {
        connecting: ["Connecting…", "Waiting for the bridge."],
        disconnected: ["Connection lost", "Reconnecting to the bridge…"],
        offline: ["REAPER is not running", "Start REAPER to continue."],
        no_project: ["No project open", "Open a project in REAPER to continue."],
    };

    const TEMPLATE = `
        <style>
            :host {
                position: absolute;
                inset: 0;
                z-index: 5;
                display: flex;
                align-items: center;
                justify-content: center;
                padding: 2rem;
                text-align: center;
                background: #000; /* opaque: no stale data shows through */
                color: #fafafa;
                font-family: system-ui, sans-serif;
            }
            :host([fullscreen]) {
                position: fixed;
            }
            :host([hidden]) {
                display: none;
            }
            .box {
                display: flex;
                flex-direction: column;
                align-items: center;
                gap: 0.75rem;
                max-width: 40rem;
            }
            .dot {
                width: 0.9rem;
                height: 0.9rem;
                border-radius: 50%;
                background: #f59e0b;
                animation: pulse 1.6s ease-in-out infinite;
            }
            :host([status="disconnected"]) .dot,
            :host([status="offline"]) .dot {
                background: #dc2626;
            }
            .title {
                font-size: clamp(1.5rem, 5vw, 3rem);
                font-weight: 800;
            }
            .detail {
                font-size: clamp(1rem, 2.5vw, 1.4rem);
                color: #a1a1aa;
            }
            @keyframes pulse {
                0%, 100% { opacity: 1; }
                50% { opacity: 0.25; }
            }
            @media (prefers-reduced-motion: reduce) {
                .dot { animation: none; }
            }
        </style>
        <div class="box" role="status" aria-live="polite">
            <div class="dot"></div>
            <div class="title"></div>
            <div class="detail"></div>
        </div>`;

    class ReaperStatusElement extends HTMLElement {
        constructor() {
            super();
            this.attachShadow({mode: "open"}).innerHTML = TEMPLATE;
            this._title = this.shadowRoot.querySelector(".title");
            this._detail = this.shadowRoot.querySelector(".detail");
            this._status = null;
        }

        connectedCallback() {
            if (this._status === null) this.status = "connecting";
        }

        get status() {
            return this._status;
        }

        set status(value) {
            if (value === this._status) return;
            this._status = value;
            this.setAttribute("status", value);
            const message = MESSAGES[value];
            this.hidden = !message; // "ready" (or anything unknown) hides the overlay
            if (message) {
                [this._title.textContent, this._detail.textContent] = message;
            }
        }

        /** Follows REAPER's status from an `/events` EventSource. */
        track(eventSource) {
            eventSource.addEventListener("message", (event) => {
                try {
                    const {reaper} = JSON.parse(event.data);
                    if (reaper) this.status = reaper;
                } catch (err) {
                    console.error("reaper-status: failed to parse /events payload:", err);
                }
            });
            eventSource.addEventListener("error", () => {
                this.status = "disconnected";
            });
            return this;
        }
    }

    customElements.define("reaper-status", ReaperStatusElement);
})();
