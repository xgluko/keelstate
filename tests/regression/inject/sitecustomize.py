import os, signal, shutil, time
_after = os.environ.get("GRAIL_TEST_KILL_AFTER_COPIES")
_sleep = os.environ.get("GRAIL_TEST_SLEEP_ON_FLUSH")
if _after:
    _orig = shutil.copy2
    _n = [0]
    def _copy2(*a, **k):
        r = _orig(*a, **k)
        dst = str(a[1]) if len(a) > 1 else ""
        if "/current/" in dst:
            _n[0] += 1
            if _n[0] >= int(_after):
                os.kill(os.getpid(), signal.SIGKILL)
        return r
    shutil.copy2 = _copy2
