# -*- coding: utf-8 -*-
"""Nguồn MQTT — broker mở (pcm_source.py: 'mqtt_in 이 학습한 토픽/키', nghĩa là
kênh KHÔNG khai báo trước từng topic; edge tự suy mã kênh từ tên topic và để
Odoo tự tạo channel inactive (Channel._upsert bên pcm_channel.py xử lý).

Nếu payload JSON có sẵn khóa 'ch' thì dùng thẳng (khớp với kênh đã khai báo
source_tag = topic đầy đủ). paho-mqtt chạy callback trên thread riêng nên mọi
notification được chuyển vào vòng lặp asyncio bằng call_soon_threadsafe.
"""
import asyncio
import json
import logging

import paho.mqtt.client as mqtt

from .base import SourceDriver

_logger = logging.getLogger("edge.driver.mqtt")


class MqttDriver(SourceDriver):
    kind = "mqtt"

    def __init__(self, source_cfg, channels, on_reading):
        super().__init__(source_cfg, channels, on_reading)
        self._cli = None
        self._loop = None
        self._by_tag = {c.get("tag"): c for c in channels if c.get("tag")}

    async def start(self) -> None:
        self._loop = asyncio.get_event_loop()
        auth = self.cfg.get("auth") or {}
        host, _, port = (self.cfg.get("endpoint") or "").replace("mqtt://", "").partition(":")
        self._cli = mqtt.Client()
        if auth.get("username"):
            self._cli.username_pw_set(auth["username"], auth.get("password") or "")
        self._cli.on_connect = self._on_connect
        self._cli.on_message = self._on_message
        self._cli.on_disconnect = self._on_disconnect
        self._cli.connect_async(host or "127.0.0.1", int(port or 1883), keepalive=30)
        self._cli.loop_start()

    async def stop(self) -> None:
        if self._cli:
            self._cli.loop_stop()
            self._cli.disconnect()
            self._cli = None

    def _on_connect(self, client, userdata, flags, rc):
        if rc == 0:
            client.subscribe((self.cfg.get("topic_base") or "factory") + "/#")
            self._loop.call_soon_threadsafe(self._mark_online)
        else:
            self._loop.call_soon_threadsafe(self._mark_error, "mqtt connect rc=%s" % rc)

    def _on_disconnect(self, client, userdata, rc):
        if rc != 0:
            self._loop.call_soon_threadsafe(self._mark_error, "mqtt disconnected rc=%s" % rc)

    def _on_message(self, client, userdata, msg):
        self._loop.call_soon_threadsafe(self._handle, msg.topic, msg.payload)

    def _handle(self, topic: str, raw: bytes):
        text = raw.decode(errors="replace")
        data = None
        try:
            data = json.loads(text)
        except ValueError:
            pass
        if isinstance(data, dict) and data.get("ch"):
            self._emit(data["ch"], v=data.get("v"), s=data.get("s"),
                       q=data.get("q"), stable=data.get("stable"))     # _emit đọc q (parse_quality)
            return
        ch_row = self._by_tag.get(topic)
        base = self.cfg.get("topic_base") or "factory"
        code = ch_row["code"] if ch_row else topic[len(base):].strip("/").replace("/", "_") or topic
        try:
            self._emit(code, v=float(text), q=0, stable=True)
        except ValueError:
            self._emit(code, s=text, q=0, stable=True)

    def topic_base(self) -> str:
        """Gốc topic của nguồn này: subscribe <gốc>/# làm số đo, lệnh đi
        <gốc>/cmd/<kênh>. inbound_api /api/publish cấm publish dưới gốc này
        (vừa đi vòng /api/command, vừa giả được số đo)."""
        return self.cfg.get("topic_base") or "factory"

    def cmd_topic_prefix(self) -> str:
        return "%s/cmd/" % self.topic_base()

    async def command(self, channel_code: str, cmd: str, value=None) -> dict:
        if not self._cli:
            return {"ok": False, "error": "mqtt chưa kết nối"}
        payload = value if value is not None else cmd
        self._cli.publish(self.cmd_topic_prefix() + channel_code, str(payload))
        return {"ok": True, "status": "ok"}
