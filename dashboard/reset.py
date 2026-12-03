"""Request a project reset from the local launcher. Only the launcher talks to Docker."""

from pathlib import Path
import time
from uuid import UUID

import streamlit as st

CONTROL = Path("/run/kitchen-control")


def active_launcher():
    try:
        lease = CONTROL / "listener"
        if time.time() - lease.stat().st_mtime < 15:
            return str(UUID(lease.read_text().strip()))
    except (OSError, ValueError):
        pass
    return None


def reset_controls():
    with st.expander("Reset All"):
        st.write(
            "Permanently erase every business day, order, alert, Kafka message and streaming checkpoint "
            "in this project. The dashboard will disconnect briefly and reopen with an empty kitchen."
        )
        token = active_launcher()
        if not token:
            st.info("Open Start_Project.bat and keep its window open to enable Reset All.")
            return
        # A restarted launcher or a completed reset needs a new confirmation.
        confirmed = st.checkbox("Erase all project data", key=f"confirm-{token}")
        if st.button("Reset All", type="primary", disabled=not confirmed):
            if token != active_launcher():
                st.warning("The launcher changed. Confirm again.")
                return
            try:
                (CONTROL / f"request-{token}").touch(exist_ok=False)
            except FileExistsError:
                pass
            except OSError as error:
                st.error(f"Could not send the reset request: {error}")
                return
            st.info("Reset requested. Keep the launcher open while it restarts the services.")
