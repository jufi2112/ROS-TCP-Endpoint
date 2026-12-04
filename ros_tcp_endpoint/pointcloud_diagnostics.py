"""Opt-in timing of raw and compressed ROS point clouds forwarded to Unity."""
from collections import deque
from threading import Lock


CONTROL_TOPIC = "/walkable_or/pointcloud_diagnostics_control"
METRICS = (
    "endpoint_cloud_serialize_us",
    "endpoint_cloud_frame_us",
    "endpoint_cloud_sender_wait_us",
    "endpoint_cloud_socket_write_us",
)


class PointCloudDiagnostics:
    def __init__(self, node):
        self.node = node
        self.lock = Lock()
        self.pending = deque()
        self.dropped = 0
        self.selection = None
        self.publisher = None
        self.timer = None

        try:
            from walkable_or_msgs.msg import DiagnosticEvent, DiagnosticMetric
        except ImportError:
            self.event_type = None
        else:
            self.event_type = DiagnosticEvent
            self.metric_type = DiagnosticMetric

    def configure(self, connection, topics, diagnostics_topic, enabled):
        if not enabled:
            self.disconnect(connection)
            return

        if self.event_type is None:
            if not getattr(self, "warned", False):
                self.node.get_logger().warning("Point cloud diagnostics requires walkable_or_msgs in the workspace.")
                self.warned = True
            return

        selection = (connection, frozenset(topics), diagnostics_topic)
        with self.lock:
            if self.selection == selection:
                return
            if self.publisher is None or self.publisher.topic_name != diagnostics_topic:
                previous = self.publisher
                self.publisher = self.node.create_publisher(self.event_type, diagnostics_topic, 256)
                if previous is not None:
                    self.node.destroy_publisher(previous)
            self.dropped += len(self.pending)
            self.pending.clear()
            self.selection = selection
            if self.timer is None:
                self.timer = self.node.create_timer(0.02, self.publish_pending)
            else:
                self.timer.reset()

    def disconnect(self, connection):
        with self.lock:
            if self.selection is None or self.selection[0] is not connection:
                return
            self.selection = None
            self.timer.cancel()
            self.dropped += len(self.pending)
            self.pending.clear()

    def selected(self, connection, topic):
        selection = self.selection
        if selection is not None and selection[0] is connection and topic in selection[1]:
            return selection
        return None

    def record(self, selection, topic, durations, payload_bytes):
        with self.lock:
            if self.selection is not selection:
                return
            if len(self.pending) == 256:
                self.dropped += 1
                return
            self.pending.append((topic, durations, payload_bytes))

    def publish_pending(self):
        with self.lock:
            for _ in range(min(16, len(self.pending))):
                topic, durations, payload_bytes = self.pending.popleft()
                metrics = [
                    self.metric_type(name=name, value=duration / 1000.0, unit="us")
                    for name, duration in zip(METRICS, durations)
                ]
                metrics.append(self.metric_type(
                    name="endpoint_cloud_payload_bytes", value=float(payload_bytes), unit="bytes"
                ))
                self.publisher.publish(self.event_type(
                    stamp=self.node.get_clock().now().to_msg(),
                    application="ros_tcp_endpoint",
                    component="pointcloud_forwarder",
                    category="endpoint.pointcloud",
                    subject_type="topic",
                    subject_id=topic,
                    message="cloud_forwarded",
                    diagnostics_events_dropped_total=self.dropped,
                    metrics=metrics,
                ))
