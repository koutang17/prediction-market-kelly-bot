#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""通知模块（开源导出版）。

不包含任何真实 Webhook；设置环境变量 WECOM_URL 才会真正推送。
"""
import json
import os
import urllib.request

WECOM_URL = os.getenv("WECOM_URL", "")


def send(title: str, body: str = "") -> bool:
    if not WECOM_URL:
        print("[notify] %s | %s" % (title, body.replace("\n", " ")[:200]))
        return False
    try:
        payload = {"msgtype": "text", "text": {"content": "%s\n%s" % (title, body)}}
        req = urllib.request.Request(WECOM_URL, data=json.dumps(payload).encode(),
                                     headers={"Content-Type": "application/json"})
        urllib.request.urlopen(req, timeout=10).read()
        return True
    except Exception:
        return False
