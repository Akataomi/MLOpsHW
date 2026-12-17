"""Windows ASGI benchmark harness for environments without a TCP loopback socket.
Only for in-process clients. Poll thread completions every millisecond.
"""
import asyncio
import time
import sys
import runpy

class OfflineLoop(asyncio.SelectorEventLoop):
    def _make_self_pipe(self):
        self._selector.select = lambda timeout: time.sleep(min(.001,timeout) if timeout is not None else .001) or []

    def _close_self_pipe(self):
        pass

    def _write_to_self(self):
        pass

class Policy(asyncio.DefaultEventLoopPolicy):
    _loop_factory = OfflineLoop

def setup():
    asyncio.set_event_loop_policy(Policy())

if __name__=="__main__":
    setup()
    sys.argv.pop(0)
    runpy.run_module(sys.argv[0],run_name="__main__")
