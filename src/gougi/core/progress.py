# SPDX-License-Identifier: Apache-2.0
"""Progress detector shared by calibration replay and runtime shadow mode."""
import re

def classify_line(line):
    if line.startswith("コマンドを実行"):
        return "tool", line.split("：",1)[-1][:200]
    if "失敗" in line[:20]:
        return "fail", line[:200]
    return "other", line[:200]

class ProgressClock:
    def __init__(self):
        self.seen=set(); self.last=None
    def feed(self, ts, line):
        kind,key=classify_line(line)
        novel = key not in self.seen
        self.seen.add(key)
        if novel or kind=="other":
            if self.last is None: self.last=ts
            gap=ts-self.last; self.last=ts; return gap
        return None
