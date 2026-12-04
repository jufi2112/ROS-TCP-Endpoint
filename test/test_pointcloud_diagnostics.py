# Licensed under the Apache License, Version 2.0.
"""Test raw and compressed point cloud forwarding diagnostics."""

import json
from queue import Queue
from runpy import run_path
import struct
import sys
from threading import Event
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from rclpy.serialization import deserialize_message
from rclpy.serialization import serialize_message
from sensor_msgs.msg import PointCloud2
from std_msgs.msg import String

from ros_tcp_endpoint.client import ClientThread
from ros_tcp_endpoint.pointcloud_diagnostics import METRICS, PointCloudDiagnostics
import ros_tcp_endpoint.tcp_sender as tcp_sender


RAW = "/cloud"
COMPRESSED = RAW + "/compressed"
DIAGNOSTICS = "/walkable_or/diagnostics"


class TestPointCloudDiagnostics(unittest.TestCase):
    """Exercise controls, forwarding, and connection lifecycle."""

    def setUp(self):
        """Wire the real sender and diagnostics to a fake ROS node."""
        self.node = Mock()
        self.node.create_publisher.return_value.topic_name = DIAGNOSTICS
        self.diagnostics = PointCloudDiagnostics(self.node)
        self.diagnostics.event_type = self.diagnostics.metric_type = SimpleNamespace
        self.server = Mock(pointcloud_diagnostics=self.diagnostics)
        self.sender = self.server.unity_tcp_sender = tcp_sender.UnityTcpSender(self.server)
        self.sender.connection = Event()
        self.sender.queue = Queue()
        self.client = ClientThread(None, self.server, "127.0.0.1", 0)

    def send_control(self, **fields):
        """Pass the control through the same deserializer used for Unity commands."""
        control = {"enabled": True, "diagnostics_topic": DIAGNOSTICS, **fields}
        data = serialize_message(String(data=json.dumps(control)))
        self.client.configure_pointcloud_diagnostics(self.sender.connection, data)

    def forward(self, messages):
        """Drain real serialized frames through a test socket."""
        for topic, message in messages:
            self.sender.send_unity_message(topic, message)

        connection, queue = self.sender.connection, self.sender.queue
        stop = b"stop test"
        queue.put(stop)
        sent = []

        def sendall(frame):
            if frame == stop:
                self.diagnostics.publish_pending()
                connection.set()
            else:
                sent.append(frame)

        self.sender.sender_loop(SimpleNamespace(sendall=sendall), connection, queue)
        self.assertEqual(len(sent), len(messages))
        for frame, (topic, message) in zip(sent, messages):
            topic_length, = struct.unpack_from("<I", frame)
            self.assertEqual(frame[4:4 + topic_length].decode("utf-8"), topic)
            payload_length, = struct.unpack_from("<I", frame, 4 + topic_length)
            payload = frame[8 + topic_length:]
            self.assertEqual(len(payload), payload_length)
            self.assertEqual(deserialize_message(payload, type(message)), message)
        return [call.args[0] for call in self.diagnostics.publisher.publish.call_args_list]

    def test_legacy_control(self):
        """Legacy clients select raw clouds without a topics array."""
        self.send_control(topic=RAW)
        events = self.forward([(RAW, PointCloud2()), (COMPRESSED, PointCloud2())])
        self.assertEqual([event.subject_id for event in events], [RAW])

    @unittest.skipUnless(
        len(tcp_sender.POINT_CLOUD_TYPES) == 2, "compressed interface unavailable"
    )
    def test_interleaved_topics_and_passthrough(self):
        """The sender records each actual topic and preserves every forwarded byte."""
        compressed_type = tcp_sender.POINT_CLOUD_TYPES[1]
        messages = [
            (RAW, PointCloud2(data=[1, 2, 3])),
            (COMPRESSED, compressed_type(
                format="walkableor/lzf-fields-v1", compressed_data=[4, 5]
            )),
            (RAW, PointCloud2(data=[6])),
            (COMPRESSED, compressed_type(format="walkableor/zstd-frame-v1", compressed_data=[7])),
        ]
        self.send_control(topic=RAW, topics=[RAW, COMPRESSED])
        events = self.forward(messages)
        self.assertEqual([event.subject_id for event in events], [topic for topic, _ in messages])
        for event, (_, message) in zip(events, messages):
            self.assertEqual(event.message, "cloud_forwarded")
            self.assertEqual(tuple(metric.name for metric in event.metrics[:-1]), METRICS)
            self.assertTrue(all(m.unit == "us" and m.value >= 0 for m in event.metrics[:-1]))
            self.assertEqual(event.metrics[-1].name, "endpoint_cloud_payload_bytes")
            self.assertEqual(event.metrics[-1].value, len(serialize_message(message)))

    def test_malformed_topics(self):
        """Reject invalid arrays and keep the last valid selection."""
        self.send_control(topic=RAW)
        selection = self.diagnostics.selection
        for invalid in (None, RAW, [], [RAW, ""], [" "], [RAW, 123]):
            with self.subTest(topics=invalid):
                self.send_control(topic=RAW, topics=invalid)
                self.assertIs(self.diagnostics.selection, selection)
        self.assertEqual(self.server.logwarn.call_count, 6)

    def test_control_refresh_disable_and_reconnect(self):
        """Keep samples on refresh and discard stale work across session changes."""
        self.send_control(topics=[RAW, COMPRESSED])
        connection = self.sender.connection
        selection = self.diagnostics.selected(connection, RAW)
        self.diagnostics.record(selection, RAW, (0, 0, 0, 0), 0)

        self.send_control(topics=[COMPRESSED, RAW, RAW])
        self.assertIs(self.diagnostics.selected(connection, COMPRESSED), selection)
        self.assertEqual(len(self.diagnostics.pending), 1)
        self.send_control(topic=RAW, enabled=False)
        self.assertIsNone(self.diagnostics.selected(connection, COMPRESSED))
        self.assertEqual(self.diagnostics.dropped, 1)
        self.assertFalse(self.diagnostics.pending)

        self.sender.connection = Event()
        self.sender.configure_diagnostics(connection, [RAW, COMPRESSED], DIAGNOSTICS, True)
        self.assertIsNone(self.diagnostics.selection)
        self.send_control(topics=[RAW, COMPRESSED])
        self.diagnostics.record(selection, COMPRESSED, (0, 0, 0, 0), 0)
        self.assertFalse(self.diagnostics.pending)
        self.sender.disconnect_diagnostics(connection)
        self.assertIsNotNone(self.diagnostics.selected(self.sender.connection, COMPRESSED))

    def test_failed_write(self):
        """The sender records telemetry after a successful socket write."""
        self.send_control(topic=RAW)
        self.sender.send_unity_message(RAW, PointCloud2())
        self.diagnostics.record = Mock()
        socket = Mock()
        socket.sendall.side_effect = OSError("test write failure")
        self.sender.sender_loop(socket, self.sender.connection, self.sender.queue)
        self.diagnostics.record.assert_not_called()
        self.server.logerr.assert_called_once()

    def test_raw_only_installation(self):
        """The sender imports and measures raw clouds without the optional package."""
        with patch.dict(sys.modules, {"point_cloud_interfaces.msg": None}):
            raw_only = run_path(tcp_sender.__file__, run_name="ros_tcp_endpoint._raw_only_sender")
        self.assertEqual(raw_only["POINT_CLOUD_TYPES"], (PointCloud2,))
        self.sender = self.server.unity_tcp_sender = raw_only["UnityTcpSender"](self.server)
        self.sender.connection = Event()
        self.sender.queue = Queue()
        self.send_control(topic=RAW, topics=[RAW, COMPRESSED])
        events = self.forward([(RAW, PointCloud2())])
        self.assertEqual([event.subject_id for event in events], [RAW])
