import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';
import 'dart:ui' show ImageFilter;

import 'package:anymex/controllers/settings/settings.dart';
import 'package:anymex/screens/anime/watch/chapters/models/playback_chapter.dart';
import 'package:anymex/utils/logger.dart';
import 'package:anymex/utils/player_core_visual_settings.dart';
import 'package:flutter/foundation.dart' show kDebugMode;
import 'package:flutter/material.dart';
import 'package:get/get.dart';
import 'package:http/http.dart' as http;
import 'package:media_kit/media_kit.dart';
import 'package:media_kit_video/media_kit_video.dart';

import 'package:anymex/database/data_keys/keys.dart';
import 'base_player.dart' as base;

class MediaKitPlayer extends base.BasePlayer {
  late Player _player;
  late VideoController _videoController;
  final base.PlayerConfiguration config;

  final _positionController = StreamController<Duration>.broadcast();
  final _durationController = StreamController<Duration>.broadcast();
  final _bufferController = StreamController<Duration>.broadcast();
  final _playingController = StreamController<bool>.broadcast();
  final _bufferingController = StreamController<bool>.broadcast();
  final _tracksController = StreamController<base.PlayerTracks>.broadcast();
  final _rateController = StreamController<double>.broadcast();
  final _errorController = StreamController<String>.broadcast();
  final _subtitleController = StreamController<List<String>>.broadcast();
  final _heightController = StreamController<int?>.broadcast();
  final _completedController = StreamController<bool>.broadcast();
  final _chaptersController = StreamController<List<PlaybackChapter>>.broadcast();
  bool _chaptersWatched = false;

  base.PlayerState _state = base.PlayerState();
  final List<StreamSubscription> _subscriptions = [];
  bool _isDisposed = false;

  // Network resilience state.
  String? _lastOpenedUrl;
  Map<String, String>? _lastOpenedHeaders;
  Duration _lastKnownPosition = Duration.zero;
  Timer? _reconnectTimer;
  Timer? _stallTimer;
  int _reconnectAttempt = 0;
  int _openGeneration = 0;
  bool _isReconnecting = false;
  bool _userPaused = false;
  Timer? _progressWatchdog;
  DateTime _lastProgressAt = DateTime.now();
  Duration _lastWatchdogPosition = Duration.zero;
  base.SubtitleTrack? _activeSubtitleTrack;
  base.AudioTrack? _activeAudioTrack;
  static const int _maxReconnectAttempts = 30;
  static const Duration _stallTimeout = Duration(seconds: 15);
  static const Duration _progressStallTimeout = Duration(seconds: 12);
  static const List<Duration> _reconnectDelays = [
    Duration(milliseconds: 500),
    Duration(seconds: 1),
    Duration(seconds: 2),
    Duration(seconds: 4),
    Duration(seconds: 6),
    Duration(seconds: 8),
    Duration(seconds: 10),
    Duration(seconds: 10),
  ];

  MediaKitPlayer({base.PlayerConfiguration? configuration})
      : config = configuration ??
            base.PlayerConfiguration(playerType: base.PlayerType.mediaKit);

  @override
  Stream<Duration> get positionStream => _positionController.stream;

  @override
  Stream<Duration> get durationStream => _durationController.stream;

  @override
  Stream<Duration> get bufferStream => _bufferController.stream;

  @override
  Stream<bool> get playingStream => _playingController.stream;

  @override
  Stream<bool> get bufferingStream => _bufferingController.stream;

  @override
  Stream<base.PlayerTracks> get tracksStream => _tracksController.stream;

  @override
  Stream<double> get rateStream => _rateController.stream;

  @override
  Stream<String> get errorStream => _errorController.stream;

  @override
  Stream<List<String>> get subtitleStream => _subtitleController.stream;

  @override
  Stream<int?> get heightStream => _heightController.stream;

  @override
  Stream<bool> get completedStream => _completedController.stream;

  @override
  Stream<List<PlaybackChapter>> get chaptersStream => _chaptersController.stream;

  @override
  base.PlayerState get state => _state;

  @override
  Future<void> initialize() async {
    final resolvedVo = switch (config.videoOutput) {
      'gpu-next' => Platform.isAndroid ? 'gpu-next' : null,
      'mediacodec_embed' => 'mediacodec_embed',
      'gpu' => Platform.isAndroid ? 'gpu' : null,
      'auto' => Platform.isAndroid ? 'gpu' : null,
      _ => null,
    };

    final bufferSize = config.bufferSize;

    _player = Player(
      configuration: PlayerConfiguration(
        bufferSize: bufferSize,
        libass: config.useLibass,
        libassAndroidFont: Platform.isAndroid && config.useLibass
            ? 'assets/fonts/Linotte-Regular.otf'
            : null,
        libassAndroidFontName:
            Platform.isAndroid && config.useLibass ? 'Linotte-Regular' : null,
        vo: resolvedVo,
      ),
    );

    _videoController = VideoController(
      _player,
      configuration: VideoControllerConfiguration(
        hwdec: config.hwdec,
        enableHardwareAcceleration: config.hwdec != 'no',
        androidAttachSurfaceAfterVideoParameters: true,
      ),
    );

    _setupListeners();

    try {
      final mpv = _player.platform as dynamic;
      final currentAo = config.audioOutput;
      final savedAudioLayout =
          PlayerKeys.audioChannelLayout.get<String>('auto');
      final properties = <String, String>{
        'af': 'scaletempo2=max-speed=8',
        if (currentAo != 'auto') 'ao': currentAo,
        if (Platform.isAndroid) 'volume-max': '100',
        if (Platform.isAndroid && currentAo == 'auto') 'ao': 'audiotrack',
        'hwdec': config.hwdec,
        'autosync': '30',
        // Let mpv drop late frames instead of stuttering/stalling playback.
        'framedrop': 'vo',
        'cache': 'yes',
        'cache-on-disk': 'no',
        'network-timeout': '10',
        'demuxer-readahead-secs': '20',
        'demuxer-max-bytes': '$bufferSize',
        'demuxer-max-back-bytes':
            '${(bufferSize ~/ 3).clamp(8 * 1024 * 1024, 16 * 1024 * 1024)}',
        // Ask ffmpeg's HTTP layer to recover short network interruptions
        // before mpv reports the stream as unplayable.
        'stream-lavf-o': 'reconnect=1,reconnect_streamed=1,reconnect_delay_max=5',
        if (!Platform.isAndroid && !Platform.isIOS) 'vd-lavc-threads': '4',
        if (savedAudioLayout != 'auto') 'audio-channels': savedAudioLayout,
      };
      await Future.wait(
        properties.entries.map(
          (entry) => mpv.setProperty(entry.key, entry.value),
        ),
      );
    } catch (e) {
      debugPrint('Error setting MPV optimization properties: $e');
    }

    await PlayerCoreVisualSettings.applyMpvCoreSettings(_player);
    await PlayerCoreVisualSettings.applyMpvVisualSettings(_player);
    await PlayerCoreVisualSettings.applyMpvConf(_player);
    _startProgressWatchdog();
  }

  void _startProgressWatchdog() {
    _progressWatchdog?.cancel();
    _progressWatchdog = Timer.periodic(const Duration(seconds: 2), (_) {
      if (_isDisposed || !_canAutoReconnect || _isReconnecting || _userPaused) {
        return;
      }
      if (!_state.isPlaying) return;
      if (_reconnectTimer != null) return;
      final now = DateTime.now();
      final progressed = _state.position != _lastWatchdogPosition;
      if (progressed) {
        _lastWatchdogPosition = _state.position;
        _lastProgressAt = now;
        return;
      }
      if (now.difference(_lastProgressAt) >= _progressStallTimeout) {
        _lastProgressAt = now;
        _scheduleReconnect('playback position stalled');
      }
    });
  }

  void _setupListeners() {
    _subscriptions.add(_player.stream.position.listen((position) {
      final moved = position != _lastKnownPosition;
      _state = _state.copyWith(position: position);
      if (moved) {
        _lastKnownPosition = position;
        if (!_isReconnecting && !_userPaused) {
          _lastProgressAt = DateTime.now();
          _lastWatchdogPosition = position;
        }
        if (!_isReconnecting) {
          _reconnectAttempt = 0;
          if (_state.isBuffering) {
            _armStallWatchdog();
          } else {
            _stallTimer?.cancel();
            _stallTimer = null;
          }
        }
      }
      if (!_positionController.isClosed) {
        _positionController.add(position);
      }
    }));

    _subscriptions.add(_player.stream.duration.listen((duration) {
      _state = _state.copyWith(duration: duration);
      _durationController.add(duration);
    }));

    _subscriptions.add(_player.stream.buffer.listen((buffer) {
      _state = _state.copyWith(buffer: buffer);
      _bufferController.add(buffer);
    }));

    _subscriptions.add(_player.stream.playing.listen((playing) {
      _state = _state.copyWith(isPlaying: playing);
      _playingController.add(playing);
    }));

    _subscriptions.add(_player.stream.buffering.listen((buffering) {
      _state = _state.copyWith(isBuffering: buffering);
      if (buffering) {
        _armStallWatchdog();
      } else {
        _stallTimer?.cancel();
        _stallTimer = null;
      }
      if (!_bufferingController.isClosed) {
        _bufferingController.add(buffering);
      }
    }));

    _subscriptions.add(_player.stream.tracks.listen((tracks) {
      final playerTracks = base.PlayerTracks(
        audio: tracks.audio
            .map((t) => base.AudioTrack(
                  id: t.id,
                  title: t.title,
                  language: t.language,
                ))
            .toList(),
        subtitle: tracks.subtitle.map((t) {
          return base.SubtitleTrack(
            id: t.id,
            title: t.title?.isNotEmpty == true
                ? t.title
                : (t.language?.isNotEmpty == true ? t.language : t.id),
            language: t.language,
          );
        }).toList(),
        video: tracks.video
            .map((t) => base.VideoTrack(
                  id: t.id,
                  title: t.id,
                  width: t.w,
                  height: t.h,
                  bitrate: t.bitrate?.toInt(),
                ))
            .toList(),
      );
      _tracksController.add(playerTracks);
    }));

    _subscriptions.add(_player.stream.rate.listen((rate) {
      _state = _state.copyWith(rate: rate);
      _rateController.add(rate);
    }));

    _subscriptions.add(_player.stream.error.listen((error) {
      Logger.e('Player error: $error');
      if (_isDisposed) return;
      if (_scheduleReconnect('player error: $error')) return;
      if (!_errorController.isClosed) {
        _errorController.add(error);
      }
    }));

    _subscriptions.add(_player.stream.log.listen((log) {
      // mpv is very chatty; never write every player log line to app_logs.txt
      // on the UI isolate while video is playing.
      if (kDebugMode) {
        debugPrint('mpv: $log');
      }
    }));

    _subscriptions.add(_player.stream.subtitle.listen((subtitles) {
      _subtitleController.add(subtitles);
    }));

    _subscriptions.add(_player.stream.height.listen((height) {
      _state = _state.copyWith(videoHeight: height);
      _heightController.add(height);
    }));

    _subscriptions.add(_player.stream.completed.listen((completed) {
      if (completed && !_isDisposed) {
        final duration = _state.duration;
        final position = _state.position > _lastKnownPosition
            ? _state.position
            : _lastKnownPosition;
        final endedUnexpectedly = duration <= Duration.zero ||
            position < duration - const Duration(seconds: 2);
        if (endedUnexpectedly &&
            _scheduleReconnect('unexpected end of stream')) {
          return;
        }
        if (!endedUnexpectedly) {
          _resetRecoveryState(clearUrl: false);
        }
      }
      if (!_completedController.isClosed) {
        _completedController.add(completed);
      }
    }));

    _watchContainerChapters();
  }

  void _watchContainerChapters() {
    if (_chaptersWatched) return;
    _chaptersWatched = true;
    try {
      final mpv = _player.platform as dynamic;
      mpv.observeProperty('chapter-list/count', (value) async {
        final count = int.tryParse('$value') ?? 0;
        final list = <PlaybackChapter>[];
        for (var i = 0; i < count; i++) {
          try {
            final title = await mpv.getProperty('chapter-list/$i/title');
            final time = await mpv.getProperty('chapter-list/$i/time');
            list.add(PlaybackChapter(
              title: title?.toString() ?? 'Chapter ${i + 1}',
              startSeconds: double.tryParse('$time') ?? 0.0,
            ));
          } catch (_) {}
        }
        if (!_isDisposed && !_chaptersController.isClosed) {
          _chaptersController.add(list);
        }
      });
    } catch (_) {}
  }

  bool get _canAutoReconnect {
    final url = _lastOpenedUrl;
    if (_isDisposed || url == null || url.isEmpty) return false;
    return url.startsWith('http://') || url.startsWith('https://');
  }

  void _cancelRecoveryTimers() {
    _reconnectTimer?.cancel();
    _reconnectTimer = null;
    _stallTimer?.cancel();
    _stallTimer = null;
  }

  void _resetRecoveryState({required bool clearUrl}) {
    _cancelRecoveryTimers();
    _reconnectAttempt = 0;
    _isReconnecting = false;
    if (clearUrl) {
      _lastOpenedUrl = null;
      _lastOpenedHeaders = null;
      _lastKnownPosition = Duration.zero;
    }
  }

  void _armStallWatchdog() {
    _stallTimer?.cancel();
    _stallTimer = null;
    if (!_canAutoReconnect || _userPaused || _isReconnecting) return;
    _stallTimer = Timer(_stallTimeout, () {
      _stallTimer = null;
      if (_isDisposed || _isReconnecting || _userPaused) return;
      if (!_state.isBuffering) return;
      _scheduleReconnect('playback stalled while buffering');
    });
  }

  bool _scheduleReconnect(String reason) {
    if (!_canAutoReconnect) return false;
    if (_isReconnecting || _reconnectTimer != null) return true;
    if (_reconnectAttempt >= _maxReconnectAttempts) return false;
    _isReconnecting = true;
    _stallTimer?.cancel();
    _stallTimer = null;
    final delayIndex =
        _reconnectAttempt.clamp(0, _reconnectDelays.length - 1).toInt();
    final delay = _reconnectDelays[delayIndex];
    _reconnectAttempt++;
    _state = _state.copyWith(isBuffering: true);
    if (!_bufferingController.isClosed) {
      _bufferingController.add(true);
    }
    Logger.w(
      'Player connection lost ($reason); reconnecting in '
      '${delay.inMilliseconds}ms (attempt $_reconnectAttempt/$_maxReconnectAttempts)',
    );
    _reconnectTimer = Timer(delay, () {
      _reconnectTimer = null;
      unawaited(_reconnect());
    });
    return true;
  }

  Duration _resumePosition() {
    var position =
        _state.position > _lastKnownPosition ? _state.position : _lastKnownPosition;
    final duration = _state.duration;
    if (duration > const Duration(seconds: 5)) {
      final latestSafe = duration - const Duration(seconds: 2);
      if (position > latestSafe) position = latestSafe;
    }
    if (position < Duration.zero) return Duration.zero;
    if (position > const Duration(seconds: 2)) {
      position -= const Duration(milliseconds: 500);
    }
    return position;
  }

  Future<void> _reconnect() async {
    if (_isDisposed || !_canAutoReconnect) return;
    final url = _lastOpenedUrl!;
    final generation = _openGeneration;
    final position = _resumePosition();
    try {
      Logger.i(
        'Reconnecting player stream at ${position.inMilliseconds}ms '
        '(attempt $_reconnectAttempt/$_maxReconnectAttempts)',
      );
      await _player.open(
        Media(
          url,
          httpHeaders: _lastOpenedHeaders,
          start: position,
        ),
      );
      if (_isDisposed || generation != _openGeneration) return;
      if (_state.rate != 1.0) {
        await _player.setRate(_state.rate);
      }
      if (_userPaused) {
        await _player.pause();
      }
      _isReconnecting = false;
      _lastProgressAt = DateTime.now();
      _lastWatchdogPosition = position;
      _armStallWatchdog();
      final sub = _activeSubtitleTrack;
      if (sub != null && sub.url != null || (sub?.data?.isNotEmpty ?? false)) {
        try {
          await setSubtitleTrack(sub!);
        } catch (_) {}
      }
      final audio = _activeAudioTrack;
      if (audio != null && audio.url != null) {
        try {
          await setAudioTrack(audio);
        } catch (_) {}
      }
    } catch (e) {
      if (_isDisposed || generation != _openGeneration) return;
      _isReconnecting = false;
      if (!_scheduleReconnect('reconnect failed: $e')) {
        _finishReconnect(error: 'Reconnect failed: $e');
      }
    }
  }

  void _finishReconnect({String? error}) {
    _cancelRecoveryTimers();
    _isReconnecting = false;
    _state = _state.copyWith(isBuffering: false);
    if (!_bufferingController.isClosed) {
      _bufferingController.add(false);
    }
    if (error != null && !_errorController.isClosed) {
      _errorController.add(error);
    }
  }

  @override
  Future<void> open(
    String url, {
    Map<String, String>? headers,
    Duration? startPosition,
  }) async {
    final resolvedUrl = _resolveMediaUrl(url);
    final generation = ++_openGeneration;
    _resetRecoveryState(clearUrl: true);
    _userPaused = false;
    if (resolvedUrl.isEmpty) {
      await _player.open(Media(''));
      return;
    }
    final isNetwork = resolvedUrl.startsWith('http://') ||
        resolvedUrl.startsWith('https://');
    if (isNetwork) {
      _lastOpenedUrl = resolvedUrl;
      _lastOpenedHeaders =
          headers == null ? null : Map<String, String>.from(headers);
    }
    _lastKnownPosition = startPosition ?? Duration.zero;
    _lastWatchdogPosition = startPosition ?? Duration.zero;
    _lastProgressAt = DateTime.now();
    _activeSubtitleTrack = null;
    _activeAudioTrack = null;
    debugPrint('Opening video: $resolvedUrl');
    try {
      await _player.open(
        Media(resolvedUrl, httpHeaders: headers, start: startPosition),
      );
    } catch (e) {
      if (_isDisposed || generation != _openGeneration) return;
      if (!_scheduleReconnect('open failed: $e')) rethrow;
    }
  }

  String _resolveMediaUrl(String url) {
    final trimmed = url.trim();
    if (trimmed.isEmpty) return trimmed;
    if (trimmed.startsWith('file://')) {
      try {
        return Uri.parse(trimmed).toFilePath();
      } catch (_) {
        return trimmed;
      }
    }
    final uri = Uri.tryParse(trimmed);
    if (uri != null &&
        uri.hasScheme &&
        !(Platform.isWindows && RegExp(r'^[a-zA-Z]:[\\/]').hasMatch(trimmed))) {
      return trimmed;
    }
    return trimmed;
  }

  @override
  Future<void> seek(Duration position) async {
    _lastProgressAt = DateTime.now();
    _lastWatchdogPosition = position;
    _lastKnownPosition = position;
    await _player.seek(position);
  }

  @override
  Future<void> play() async {
    _userPaused = false;
    _lastProgressAt = DateTime.now();
    _lastWatchdogPosition = _state.position;
    await _player.play();
  }

  @override
  Future<void> pause() async {
    _userPaused = true;
    await _player.pause();
  }

  @override
  Future<void> stop() async {
    _userPaused = true;
    _openGeneration++;
    _resetRecoveryState(clearUrl: true);
    await _player.stop();
  }

  @override
  Future<void> playOrPause() async {
    _userPaused = _state.isPlaying;
    await _player.playOrPause();
  }

  @override
  Future<void> setRate(double rate) async {
    await _player.setRate(rate);
  }

  @override
  Future<void> setVolume(double volume) async {
    await _player.setVolume(volume * 100);
    _state = _state.copyWith(volume: volume);
  }

  @override
  Future<void> setVideoTrack(base.VideoTrack track) async {
    print(
        'trying video track: ${track.id} - ${track.title} (${track.width}x${track.height})');
    final mediaKitTrack = _player.state.tracks.video.firstWhere(
      (t) => t.id == track.id,
      orElse: () => _player.state.tracks.video.first,
    );
    print(
        'Setting video track: ${mediaKitTrack.id} - ${mediaKitTrack.title} (${mediaKitTrack.w}x${mediaKitTrack.h})');

    await _player.setVideoTrack(mediaKitTrack);
  }

  @override
  Future<void> setAudioTrack(base.AudioTrack track) async {
    if (track.id == 'no') {
      _activeAudioTrack = null;
      await _player.setAudioTrack(AudioTrack.no());
      return;
    }

    if (track.id == 'auto') {
      _activeAudioTrack = null;
      await _player.setAudioTrack(AudioTrack.auto());
      return;
    }

    if (track.url != null) {
      _activeAudioTrack = track;
      await _player
          .setAudioTrack(AudioTrack.uri(track.url!, title: track.title));
      return;
    }

    final mediaKitTrack = _player.state.tracks.audio.firstWhere(
      (t) => t.id.trim() == track.id.trim(),
      orElse: () => _player.state.tracks.audio.first,
    );
    _activeAudioTrack = track;
    await _player.setAudioTrack(mediaKitTrack);
  }

  @override
  Future<void> setSubtitleTrack(base.SubtitleTrack track) async {
    if (track.id == 'no') {
      _activeSubtitleTrack = null;
      await _player.setSubtitleTrack(SubtitleTrack.no());
      return;
    }

    if (track.id == 'auto') {
      _activeSubtitleTrack = null;
      await _player.setSubtitleTrack(SubtitleTrack.auto());
      return;
    }

    _activeSubtitleTrack = track;

    if (track.data != null && track.data!.isNotEmpty) {
      await _player.setSubtitleTrack(
        SubtitleTrack.data(
          track.data!,
          title: track.title,
          language: track.language,
        ),
      );
      return;
    }

    if (track.url != null) {
      var url = track.url!;
      if (!url.startsWith('http://') &&
          !url.startsWith('https://') &&
          !url.startsWith('file://') &&
          _lastOpenedUrl != null) {
        try {
          url = Uri.parse(_lastOpenedUrl!).resolve(url).toString();
        } catch (_) {}
      }
      final rawPath = url.startsWith('file://')
          ? url.replaceFirst('file://', '')
          : url;
      final localFile = File(rawPath);
      if (!url.startsWith('http://') && !url.startsWith('https://') && localFile.existsSync()) {
        try {
          final bytes = await localFile.readAsBytes();
          String content;
          try {
            content = utf8.decode(bytes);
          } catch (_) {
            content = latin1.decode(bytes);
          }
          await _player.setSubtitleTrack(
            SubtitleTrack.data(
              content,
              title: track.title,
              language: track.language,
            ),
          );
          return;
        } catch (_) {}
      }

      if (url.startsWith('http://') || url.startsWith('https://')) {
        // Extension subtitles frequently need the video's Referer/UA headers.
        // Load them ourselves and hand the text to mpv so protected subtitle
        // URLs still work.
        try {
          final headers = track.headers ?? _lastOpenedHeaders;
          final response = await http
              .get(Uri.parse(url), headers: headers ?? const {})
              .timeout(const Duration(seconds: 15));
          if (response.statusCode == 200 && response.bodyBytes.isNotEmpty) {
            String content;
            try {
              content = utf8.decode(response.bodyBytes);
            } catch (_) {
              content = latin1.decode(response.bodyBytes);
            }
            await _player.setSubtitleTrack(
              SubtitleTrack.data(
                content,
                title: track.title,
                language: track.language,
              ),
            );
            return;
          }
        } catch (_) {}
      }

      await _player.setSubtitleTrack(
        SubtitleTrack.uri(
          url,
          title: track.title,
          language: track.language,
        ),
      );
      return;
    }

    final mediaKitTrack = _player.state.tracks.subtitle.firstWhere(
      (t) => t.id == track.id,
      orElse: () => _player.state.tracks.subtitle.first,
    );
    await _player.setSubtitleTrack(mediaKitTrack);
  }

  @override
  Future<void> setSubtitleDelay(Duration delay) async {
    final seconds = delay.inMicroseconds / 1000000.0;
    (_player.platform as dynamic).setProperty('sub-delay', seconds.toString());
  }

  @override
  Future<void> setAudioDelay(Duration delay) async {
    final seconds = delay.inMicroseconds / 1000000.0;
    try {
      (_player.platform as dynamic)
          .setProperty('audio-delay', seconds.toString());
    } catch (e) {
      debugPrint('Error setting audio-delay: $e');
    }
  }

  @override
  Future<void> setAudioChannelLayout(String layout) async {
    try {
      final mpv = _player.platform as dynamic;
      await mpv.setProperty('audio-channels', layout);
    } catch (e) {
      debugPrint('Error setting audio-channels: $e');
    }
  }

  @override
  Future<Uint8List?> screenshot({
    bool includeSubtitles = true,
    String format = 'image/png',
  }) async {
    try {
      return await _player.screenshot(
        includeLibassSubtitles: includeSubtitles,
        format: format,
      );
    } catch (e) {
      debugPrint('Screenshot failed: $e');
      return null;
    }
  }

  @override
  Future<void> setHardwareDecoding(String mode) async {
    debugPrint('Hardware decoding change requires player reinitialization');
  }

  @override
  Widget getVideoWidget({
    BoxFit? fit,
    double? width,
    double? height,
  }) {
    if (_isDisposed) return const SizedBox.shrink();

    return Obx(() {
      final ambient = Get.isRegistered<Settings>() &&
          Get.find<Settings>().ambientMode.value;

      final primaryVideo = Video(
        filterQuality: FilterQuality.low,
        controls: null,
        controller: _videoController,
        fit: fit ?? BoxFit.contain,
        fill: ambient ? Colors.transparent : Colors.black,
        resumeUponEnteringForegroundMode: true,
        subtitleViewConfiguration:
            SubtitleViewConfiguration(visible: config.useLibass),
      );

      if (!ambient) return primaryVideo;

      return ColoredBox(
        color: Colors.black,
        child: Stack(
          fit: StackFit.expand,
          children: [
            IgnorePointer(
              child: ClipRect(
                child: ValueListenableBuilder<int?>(
                  valueListenable: _videoController.id,
                  builder: (context, textureId, _) {
                    if (textureId == null) return const SizedBox.shrink();
                    return ValueListenableBuilder<Rect?>(
                      valueListenable: _videoController.rect,
                      builder: (context, rect, _) {
                        if (rect == null ||
                            rect.width <= 0 ||
                            rect.height <= 0) {
                          return const SizedBox.shrink();
                        }
                        // Blur a quarter-resolution copy of the frame and
                        // upscale it. Blurring the full-resolution texture on
                        // every frame is very expensive on mid-range GPUs.
                        final blurWidth =
                            (rect.width / 4).clamp(64.0, 480.0).toDouble();
                        final blurHeight =
                            (rect.height / 4).clamp(64.0, 480.0).toDouble();
                        return RepaintBoundary(
                          child: Opacity(
                            opacity: 0.45,
                            child: FittedBox(
                              fit: BoxFit.cover,
                              child: ClipRect(
                                child: SizedBox(
                                  width: blurWidth,
                                  height: blurHeight,
                                  child: ImageFiltered(
                                    imageFilter: ImageFilter.blur(
                                      sigmaX: 6,
                                      sigmaY: 6,
                                      tileMode: TileMode.decal,
                                    ),
                                    child: Texture(
                                      textureId: textureId,
                                      filterQuality: FilterQuality.low,
                                    ),
                                  ),
                                ),
                              ),
                            ),
                          ),
                        );
                      },
                    );
                  },
                ),
              ),
            ),
            primaryVideo,
          ],
        ),
      );
    });
  }

  @override
  Future<void> dispose() async {
    if (_isDisposed) return;

    _isDisposed = true;
    _openGeneration++;
    _progressWatchdog?.cancel();
    _progressWatchdog = null;
    _cancelRecoveryTimers();

    for (final s in _subscriptions) {
      s.cancel();
    }
    _subscriptions.clear();

    try {
      await _player.stop();
    } catch (_) {}

    await Future.delayed(const Duration(milliseconds: 300));

    try {
      await _player.dispose();
    } catch (e) {
      Logger.e('Error during _player.dispose(): $e');
    }

    await Future.wait([
      _positionController.close(),
      _durationController.close(),
      _bufferController.close(),
      _playingController.close(),
      _bufferingController.close(),
      _tracksController.close(),
      _rateController.close(),
      _errorController.close(),
      _subtitleController.close(),
      _heightController.close(),
      _completedController.close(),
      _chaptersController.close(),
    ]);
  }

  Player get nativePlayer => _player;

  VideoController get nativeVideoController => _videoController;

  @override
  Future<void> toggleVideoFit(BoxFit fit) {
    return Future.value();
  }
}
