from __future__ import annotations

import unittest
from pathlib import Path


class SilentFrontendContractTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.base = Path(__file__).parent
        cls.template = (cls.base / "templates" / "miniapp" / "index.html").read_text(encoding="utf-8")
        cls.views = (cls.base / "views.py").read_text(encoding="utf-8")
        cls.assets = cls.base / "static" / "miniapp"
        cls.haptics = (cls.assets / "haptic-manager.js").read_text(encoding="utf-8")

    def test_effect_engine_assets_and_controls_are_physically_removed(self) -> None:
        self.assertFalse((self.assets / "sound-manager.js").exists())
        self.assertFalse((self.assets / "sounds").exists())
        for token in ("playSoundEffect", "SoundManager", "soundSettings", "soundEnabledSetting", "achievementSoundsEnabledSetting", "sounds/", "aiVoiceStartCue"):
            self.assertNotIn(token, self.template)
        shell = self.views.split("const SHELL_ASSETS = [", 1)[1].split("];", 1)[0]
        for token in ("sound-manager", "sounds/", "_sound_url"):
            self.assertNotIn(token, shell, "service worker still precaches UI audio")
        for token in ('_miniapp_asset_stamp("sounds/', '_versioned_static("miniapp/sounds/'):
            self.assertNotIn(token, self.views, "app still versions removed UI audio")

    def test_independent_haptics_are_versioned_and_precached(self) -> None:
        tag = "{% static 'miniapp/haptic-manager.js' %}?v={{ miniapp_asset_version }}"
        self.assertIn(tag, self.template)
        self.assertLess(self.template.index(tag), self.template.index("{% static 'miniapp/push.js' %}"))
        self.assertIn('_miniapp_asset_stamp("haptic-manager.js")', self.views)
        self.assertIn('_versioned_static("miniapp/haptic-manager.js")', self.views)
        self.assertIn('"{haptic_manager_url}",', self.views)
        self.assertIn('id="hapticsEnabledSetting"', self.template)
        self.assertIn('vydno.haptics.enabled', self.haptics)
        for token in ("new Audio", "AudioContext", ".play(", "vydno.sound."):
            self.assertNotIn(token, self.haptics)

    def test_microphone_capture_and_upload_remain_without_cue_wait(self) -> None:
        source = self.template.split("function startAiVoiceRecording()", 1)[1].split("function setupAiVoice()", 1)[0]
        self.assertIn("navigator.mediaDevices.getUserMedia({ audio: true })", source)
        self.assertIn("new MediaRecorder(", source)
        self.assertIn("recorder.start(250)", source)
        self.assertIn("releaseAiVoiceStream()", source)
        self.assertIn("uploadAiVoiceRecording(chunks, completedMimeType", source)
        self.assertNotIn(".play(", source)
        self.assertNotIn("setTimeout", source)
        self.assertIn('formData.append("audio", blob, aiVoiceFilename(detectedMimeType))', self.template)

    def test_financial_haptics_still_follow_confirmed_responses(self) -> None:
        cases = (
            ("confirmTransactionDraft", "cancelTransactionDraft"),
            ("confirmAccountDraft", "cancelAccountDraft"),
            ("confirmSavingTaskDraft", "setupSavingTaskForms"),
            ("confirmTransferDraft", "cancelTransferDraft"),
            ("confirmDebtDraft", "cancelDebtDraft"),
            ("confirmHistoryDraft", "setupHistoryForms"),
        )
        for current, following in cases:
            with self.subTest(current=current):
                source = self.template.split(f"function {current}", 1)[1].split(f"function {following}", 1)[0]
                self.assertIn('triggerHaptic("success", { eventKey:', source)
                self.assertLess(source.index(".then(function"), source.index('triggerHaptic("success"'))


if __name__ == "__main__":
    unittest.main()
