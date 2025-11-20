// Copyright 2021 The Chromium Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file.

// ignore_for_file: avoid_print, unused_import

import 'dart:async';
import 'dart:math';

import 'package:firebase_core/firebase_core.dart';
import 'package:cloud_firestore/cloud_firestore.dart';
import 'package:flutter/material.dart';
import 'package:flutter/scheduler.dart';
import 'package:http/http.dart';
import 'firebase_options.dart';

final DateTime _appLaunchTimestamp = DateTime.now();

Future<void> main() async {
  WidgetsFlutterBinding.ensureInitialized();
  await Firebase.initializeApp(
    options: DefaultFirebaseOptions.currentPlatform,
  );
  runApp(const PerformanceApp());
}

class PerformanceApp extends StatelessWidget {
  const PerformanceApp({super.key});

  @override
  Widget build(BuildContext context) {
    return const MaterialApp(
      home: DashboardScreen(),
    );
  }
}

class DashboardScreen extends StatefulWidget {
  const DashboardScreen({super.key});

  @override
  State<DashboardScreen> createState() => _DashboardScreenState();
}

class _DashboardScreenState extends State<DashboardScreen> {
  double? _appStartupTimeMs;
  double _averageFrameTimeMs = 0;
  double _averageFps = 0;
  double? _latestNetworkLatencyMs;
  double? _memoryUsageMb;
  Timer? _networkTimer;
  Timer? _memoryTimer;
  Timer? _dashboardTimer;
  Timer? _firestoreTimer;
  Timer? _summaryTimer;
  final List<double> _recentFrameDurationsMs = <double>[];
  final List<_LatencySample> _latencySamples = <_LatencySample>[];
  final List<DateTime> _slowFrameTimestamps = <DateTime>[];
  final Random _random = Random();
  late final StreamController<PerformanceSnapshot> _snapshotController;
  PerformanceSnapshot? _latestSnapshot;
  SummaryReport? _latestSummary;
  late final FirebaseFirestore _firestore;
  CollectionReference<Map<String, dynamic>> get _snapshotsCollection =>
      _firestore.collection('performanceSnapshots');

  @override
  void initState() {
    super.initState();
    _firestore = FirebaseFirestore.instance;
    _snapshotController = StreamController<PerformanceSnapshot>.broadcast();
    _recordStartupTime();
    _startFrameMonitoring();
    _startNetworkMonitoring();
    _startMemorySimulation();
    _startDashboardTicker();
    _startFirestoreWriter();
    _startSummaryTimer();
  }

  @override
  void dispose() {
    SchedulerBinding.instance.removeTimingsCallback(_handleFrameTimings);
    _networkTimer?.cancel();
    _memoryTimer?.cancel();
    _dashboardTimer?.cancel();
    _firestoreTimer?.cancel();
    _summaryTimer?.cancel();
    _snapshotController.close();
    super.dispose();
  }

  void _recordStartupTime() {
    WidgetsBinding.instance.addPostFrameCallback((_) {
      final double elapsed =
          DateTime.now().difference(_appLaunchTimestamp).inMilliseconds.toDouble();
      _appStartupTimeMs = elapsed;
    });
  }

  void _startFrameMonitoring() {
    SchedulerBinding.instance.addTimingsCallback(_handleFrameTimings);
  }

  void _handleFrameTimings(List<FrameTiming> timings) {
    if (!mounted || timings.isEmpty) {
      return;
    }
    for (final FrameTiming timing in timings) {
      final double duration =
          timing.totalSpan.inMicroseconds.toDouble() / 1000.0;
      _recentFrameDurationsMs.add(duration);
      if (_recentFrameDurationsMs.length > 120) {
        _recentFrameDurationsMs.removeAt(0);
      }
      if (duration > 16.7) {
        _slowFrameTimestamps.add(DateTime.now());
      }
    }
    final double average = _recentFrameDurationsMs.isEmpty
        ? 0
        : _recentFrameDurationsMs.reduce((a, b) => a + b) /
            _recentFrameDurationsMs.length;
    _averageFrameTimeMs = average;
    _averageFps = average == 0 ? 0 : 1000 / average;
  }

  void _startNetworkMonitoring() {
    _networkTimer?.cancel();
    _measureNetworkLatency();
    _networkTimer = Timer.periodic(const Duration(seconds: 15), (_) {
      _measureNetworkLatency();
    });
  }

  Future<void> _measureNetworkLatency() async {
    final Stopwatch stopwatch = Stopwatch()..start();
    try {
      await get(Uri.parse('https://jsonplaceholder.typicode.com/todos/1'));
      stopwatch.stop();
      _latestNetworkLatencyMs = stopwatch.elapsedMilliseconds.toDouble();
      _latencySamples.add(
        _LatencySample(
          timestamp: DateTime.now(),
          latencyMs: _latestNetworkLatencyMs!,
        ),
      );
    } catch (e) {
      stopwatch.stop();
      _latestNetworkLatencyMs = null;
      debugPrint('Network latency check failed: $e');
    }
  }

  void _startMemorySimulation() {
    _memoryTimer?.cancel();
    _memoryUsageMb ??= 150 + _random.nextDouble() * 50;
    _memoryTimer = Timer.periodic(const Duration(seconds: 5), (_) {
      final double delta = (_random.nextDouble() - 0.5) * 10;
      _memoryUsageMb = (_memoryUsageMb ?? 150) + delta;
      _memoryUsageMb = _memoryUsageMb!.clamp(100, 300);
    });
  }

  void _startDashboardTicker() {
    _dashboardTimer?.cancel();
    _emitSnapshot();
    _dashboardTimer = Timer.periodic(const Duration(seconds: 1), (_) {
      _emitSnapshot();
    });
  }

  void _startFirestoreWriter() {
    _firestoreTimer?.cancel();
    _firestoreTimer = Timer.periodic(const Duration(seconds: 10), (_) async {
      if (_latestSnapshot == null) {
        return;
      }
      try {
        await _snapshotsCollection.add(_latestSnapshot!.toJson());
      } catch (e) {
        debugPrint('Failed to persist snapshot: $e');
      }
    });
  }

  void _emitSnapshot() {
    if (_snapshotController.isClosed) {
      return;
    }
    _pruneOldMeasurements();
    final PerformanceSnapshot snapshot = PerformanceSnapshot(
      startupTimeMs: _appStartupTimeMs,
      averageFps: _averageFps,
      averageFrameTimeMs: _averageFrameTimeMs,
      networkLatencyMs: _latestNetworkLatencyMs,
      memoryUsageMb: _memoryUsageMb,
    );
    _latestSnapshot = snapshot;
    _snapshotController.add(snapshot);
  }

  void _startSummaryTimer() {
    _summaryTimer?.cancel();
    _summaryTimer = Timer.periodic(const Duration(seconds: 30), (_) {
      _generateSummary();
    });
  }

  Future<void> _generateSummary() async {
    _pruneOldMeasurements();
    final double averageFps = _averageFps;
    final double? maxLatency = _latencySamples.isEmpty
        ? null
        : _latencySamples
            .map((sample) => sample.latencyMs)
            .reduce((a, b) => a > b ? a : b);
    final int slowFrames = _slowFrameTimestamps.length;

    final SummaryReport report = SummaryReport(
      generatedAt: DateTime.now(),
      averageFps: averageFps,
      highestNetworkDelayMs: maxLatency,
      slowFrameCount: slowFrames,
    );
    _latestSummary = report;

    if (mounted) {
      setState(() {});
    }
  }

  void _pruneOldMeasurements() {
    final DateTime cutoff = DateTime.now().subtract(const Duration(seconds: 30));
    _latencySamples.removeWhere((sample) => sample.timestamp.isBefore(cutoff));
    _slowFrameTimestamps.removeWhere((timestamp) => timestamp.isBefore(cutoff));
  }

  @override
  Widget build(BuildContext context) {
    final bool summaryReady = _latestSummary != null;
    return Scaffold(
      appBar: AppBar(
        title: const Text('Firebase Performance Example'),
        actions: <Widget>[
          IconButton(
            icon: const Icon(Icons.analytics),
            tooltip: 'View Summary',
            onPressed: summaryReady
                ? () {
                    Navigator.of(context).push(
                      MaterialPageRoute<SummaryScreen>(
                        builder: (BuildContext context) => SummaryScreen(
                          report: _latestSummary!,
                        ),
                      ),
                    );
                  }
                : null,
          ),
        ],
      ),
      body: Padding(
        padding: const EdgeInsets.all(16.0),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.start,
          children: <Widget>[
            Expanded(
              child: StreamBuilder<PerformanceSnapshot>(
                stream: _snapshotController.stream,
                initialData: _latestSnapshot,
                builder: (BuildContext context,
                    AsyncSnapshot<PerformanceSnapshot> snapshot) {
                  final PerformanceSnapshot? data = snapshot.data;
                  return ListView(
                    children: <Widget>[
                      _MetricTile(
                        title: 'App startup time',
                        value: data?.startupTimeMs == null
                            ? 'Measuring...'
                            : '${data!.startupTimeMs!.toStringAsFixed(1)} ms',
                      ),
                      _MetricTile(
                        title: 'Average FPS',
                        value:
                            data?.averageFps == null || data!.averageFps == 0
                                ? 'Calculating...'
                                : data.averageFps!.toStringAsFixed(1),
                      ),
                      _MetricTile(
                        title: 'Average frame time',
                        value: data?.averageFrameTimeMs == null ||
                                data!.averageFrameTimeMs == 0
                            ? 'Calculating...'
                            : '${data.averageFrameTimeMs!.toStringAsFixed(2)} ms',
                      ),
                      _MetricTile(
                        title: 'Network latency',
                        value: data?.networkLatencyMs == null
                            ? 'Waiting for sample...'
                            : '${data!.networkLatencyMs!.toStringAsFixed(0)} ms',
                      ),
                      _MetricTile(
                        title: 'Memory usage (simulated)',
                        value: data?.memoryUsageMb == null
                            ? 'Estimating...'
                            : '${data!.memoryUsageMb!.toStringAsFixed(1)} MB',
                      ),
                    ],
                  );
                },
              ),
            ),
            const SizedBox(height: 24),
            Text(
              summaryReady
                  ? 'Summary updated ${_latestSummary!.generatedAt.toLocal()}'
                  : 'Summary report will appear after 30 seconds.',
            ),
            const SizedBox(height: 8),
            Align(
              alignment: Alignment.centerRight,
              child: ElevatedButton(
                onPressed: summaryReady
                    ? () {
                        Navigator.of(context).push(
                          MaterialPageRoute<SummaryScreen>(
                            builder: (BuildContext context) => SummaryScreen(
                              report: _latestSummary!,
                            ),
                          ),
                        );
                      }
                    : null,
                child: const Text('View Summary Screen'),
              ),
            ),
          ],
        ),
      ),
    );
  }
}

class SummaryScreen extends StatelessWidget {
  const SummaryScreen({super.key, required this.report});

  final SummaryReport report;

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      appBar: AppBar(
        title: const Text('Summary Report'),
      ),
      body: Padding(
        padding: const EdgeInsets.all(16.0),
        child: SummaryCard(report: report),
      ),
    );
  }
}

class _MetricTile extends StatelessWidget {
  const _MetricTile({
    required this.title,
    required this.value,
  });

  final String title;
  final String value;

  @override
  Widget build(BuildContext context) {
    return Padding(
      padding: const EdgeInsets.only(bottom: 8.0),
      child: Row(
        mainAxisAlignment: MainAxisAlignment.spaceBetween,
        children: <Widget>[
          Text(title, style: Theme.of(context).textTheme.bodyLarge),
          Text(
            value,
            style: Theme.of(context)
                .textTheme
                .bodyLarge
                ?.copyWith(fontWeight: FontWeight.bold),
          ),
        ],
      ),
    );
  }
}

class SummaryCard extends StatelessWidget {
  const SummaryCard({required this.report, super.key});

  final SummaryReport report;

  @override
  Widget build(BuildContext context) {
    return Card(
      elevation: 2,
      child: Padding(
        padding: const EdgeInsets.all(16.0),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.start,
          children: <Widget>[
            Text(
              'Summary (last 30s)',
              style: Theme.of(context).textTheme.titleMedium,
            ),
            const SizedBox(height: 8),
            _SummaryRow(
              label: 'Average FPS',
              value: report.averageFps.toStringAsFixed(1),
            ),
            _SummaryRow(
              label: 'Highest network delay',
              value: report.highestNetworkDelayMs == null
                  ? 'N/A'
                  : '${report.highestNetworkDelayMs!.toStringAsFixed(0)} ms',
            ),
            _SummaryRow(
              label: 'Slow frames detected',
              value: report.slowFrameCount.toString(),
            ),
            Text(
              'Generated at: ${report.generatedAt.toLocal()}',
              style: Theme.of(context).textTheme.bodySmall,
            ),
          ],
        ),
      ),
    );
  }
}

class _SummaryRow extends StatelessWidget {
  const _SummaryRow({required this.label, required this.value});

  final String label;
  final String value;

  @override
  Widget build(BuildContext context) {
    return Padding(
      padding: const EdgeInsets.symmetric(vertical: 4.0),
      child: Row(
        mainAxisAlignment: MainAxisAlignment.spaceBetween,
        children: <Widget>[
          Text(label),
          Text(
            value,
            style: const TextStyle(fontWeight: FontWeight.bold),
          ),
        ],
      ),
    );
  }
}

class PerformanceSnapshot {
  PerformanceSnapshot({
    required this.startupTimeMs,
    required this.averageFps,
    required this.averageFrameTimeMs,
    required this.networkLatencyMs,
    required this.memoryUsageMb,
  });

  final double? startupTimeMs;
  final double? averageFps;
  final double? averageFrameTimeMs;
  final double? networkLatencyMs;
  final double? memoryUsageMb;

  Map<String, dynamic> toJson() {
    return <String, dynamic>{
      'startupTimeMs': startupTimeMs,
      'averageFps': averageFps,
      'averageFrameTimeMs': averageFrameTimeMs,
      'networkLatencyMs': networkLatencyMs,
      'memoryUsageMb': memoryUsageMb,
      'createdAt': FieldValue.serverTimestamp(),
    };
  }
}

class SummaryReport {
  SummaryReport({
    required this.generatedAt,
    required this.averageFps,
    required this.highestNetworkDelayMs,
    required this.slowFrameCount,
  });

  final DateTime generatedAt;
  final double averageFps;
  final double? highestNetworkDelayMs;
  final int slowFrameCount;
}

class _LatencySample {
  _LatencySample({required this.timestamp, required this.latencyMs});

  final DateTime timestamp;
  final double latencyMs;
}
