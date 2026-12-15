'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const miniapp = path.join(__dirname, 'static', 'miniapp');
const template = fs.readFileSync(path.join(__dirname, 'templates', 'miniapp', 'index.html'), 'utf8');
const views = fs.readFileSync(path.join(__dirname, 'views.py'), 'utf8');
const asset = name => path.join(miniapp, name);

test('shipped PWA has no UI audio engine, effects, settings or precache', () => {
  assert.equal(fs.existsSync(asset('sound-manager.js')), false);
  assert.equal(fs.existsSync(path.join(miniapp, 'sounds')), false);
  assert.equal(/sound-manager\.js|sounds\/|soundSettingsCard|soundPreviewButton|soundEnabledSetting|achievementSoundsEnabledSetting|playSoundEffect|aiVoiceStartCue/.test(template), false, 'PWA template still references UI audio');
  const shell = views.match(/const SHELL_ASSETS = \[([\s\S]*?)\];/);
  assert.ok(shell, 'service worker shell asset list must remain explicit');
  assert.equal(/sound_manager_url|success_sound_url|achievement_sound_url|notify_sound_url|voice_start_sound_url|voice_stop_sound_url|error_sound_url|sounds\/|sound-manager\.js/.test(shell[1]), false, 'service worker still precaches UI audio');
  assert.equal(/_miniapp_asset_stamp\("sounds\/|_versioned_static\("miniapp\/sounds\//.test(views), false, 'app still versions removed UI audio');
});

test('voice capture survives without a start/stop sound or cue wait', () => {
  assert.ok(/navigator\.mediaDevices\.getUserMedia\(\{ audio: true \}\)/.test(template), 'microphone acquisition must remain');
  assert.ok(/new MediaRecorder\(/.test(template), 'real recorder must remain');
  assert.equal(/playAiVoiceStartCue|aiVoiceStartCue|playSoundEffect|voice-start\.mp3|voice-stop\.mp3/.test(template), false, 'voice cue playback or wait remains');
});

test('preserved haptics are independent of Audio and sound preferences', () => {
  const haptic = asset('haptic-manager.js');
  assert.equal(fs.existsSync(haptic), true);
  const source = fs.readFileSync(haptic, 'utf8');
  assert.doesNotMatch(source, /new Audio\b|AudioContext|HTMLMediaElement|\.play\(|sound-manager|vydno\.sound\./);
});
