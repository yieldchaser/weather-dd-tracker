"""
ECMWF Open Data with mirror fallback.

data.ecmwf.int caps simultaneous connections and can refuse access (401/403),
throttle (429) or be down (5xx). ECMWF replicates the same files, keyless, to
its Google and AWS buckets (ecmwf-opendata sources "google" and "aws"; see the
ecmwf-open-data skill in github.com/ecmwf/ecmwf-weather-skills). A run that is
not published yet (404) or a field that does not exist (ValueError, e.g. the
ENS control member removed in IFS 50r1) is NOT retried on a mirror: the
mirrors trail the portal, never lead it.
"""
import os

import requests

SOURCES = ("ecmwf", "google", "aws")

# ecmwf-opendata wraps its index GET/HEAD in multiurl.robust, which retries a
# connection error up to 500 times, 120 s apart: a dead portal would stall the
# job until its timeout and the mirrors would never be tried. Bound it.
try:
    import ecmwf.opendata.client as _odc
    from multiurl import robust as _robust

    def _bounded_robust(call, *args, **kwargs):
        return _robust(call, maximum_tries=3, retry_after=10)

    _odc.robust = _bounded_robust
except Exception:  # noqa: BLE001  (client missing: callers fail on import anyway)
    pass
_RETRY_STATUS = {401, 403, 429, 500, 502, 503, 504}


def _mirrorable(e):
    if isinstance(e, (requests.ConnectionError, requests.Timeout)):
        return True
    if isinstance(e, requests.HTTPError):
        code = getattr(getattr(e, "response", None), "status_code", None)
        return code in _RETRY_STATUS
    return False


_PORTAL_DOWN = False   # set after the portal fails mirrorably: skip it for the rest of this process


def _sources():
    return SOURCES[1:] if _PORTAL_DOWN else SOURCES


def client(source):
    from ecmwf.opendata import Client
    return Client(source=source)


def retrieve(**kw):
    """Client.retrieve on the first source that answers. Returns the source
    used. Raises the portal's own error when it is not a mirrorable failure,
    else the last mirror's error."""
    global _PORTAL_DOWN
    target = kw.get("target")
    last = None
    for src in _sources():
        try:
            client(src).retrieve(**kw)
            if src != "ecmwf":
                print(f"  [ECMWF-OD] served by {src} mirror (portal: {str(last)[:120] if last else 'unavailable earlier this run'})")
            return src
        except Exception as e:  # noqa: BLE001
            if target and os.path.exists(target):
                try:
                    os.remove(target)   # never leave a partial file from a failed source
                except OSError:
                    pass
            if not _mirrorable(e):
                raise
            if src == "ecmwf":
                _PORTAL_DOWN = True
            last = e
    raise last


def latest(**kw):
    """Client.latest with the same fallback rule."""
    global _PORTAL_DOWN
    last = None
    for src in _sources():
        try:
            return client(src).latest(**kw)
        except Exception as e:  # noqa: BLE001
            if not _mirrorable(e):
                raise
            if src == "ecmwf":
                _PORTAL_DOWN = True
            last = e
    raise last
