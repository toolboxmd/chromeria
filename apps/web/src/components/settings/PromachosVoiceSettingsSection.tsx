import {
  configuredSecretSources,
  secretRequestReference,
} from "@t3tools/client-runtime/secret-request";
import { hasFeatureFlag } from "@t3tools/client-runtime/state/server";
import { AuthProvidersManageScope } from "@t3tools/contracts/auth";
import {
  DEFAULT_PROMACHOS_VOICE_MODEL,
  DEFAULT_PROMACHOS_VOICE_SETTINGS,
} from "@t3tools/contracts/promachosVoice";
import type { SecretProviderId } from "@t3tools/contracts/secretReference";
import {
  isSecretReference,
  type SettingsSecretValue,
} from "@t3tools/contracts/settingsSecretValue";
import { CloudSpeechApiKey } from "@t3tools/contracts/speech";
import { T, useGT, useLocale, useMessages } from "gt-react";
import * as Schema from "effect/Schema";
import { useState } from "react";

import { useEnvironmentScope } from "../../state/session";
import {
  formatVoiceSpeedLabel,
  PROMACHOS_VOICE_LANGUAGE_OPTIONS,
  PROMACHOS_VOICE_PRESET_VOICES,
  PROMACHOS_VOICE_SPEED_OPTIONS,
} from "../promachos/voice/promachosVoiceOptions";
import { Button } from "../ui/button";
import { Input } from "../ui/input";
import { Select, SelectItem, SelectPopup, SelectTrigger, SelectValue } from "../ui/select";
import { SecretInput } from "./SecretInput";
import { SecretSourceSelect } from "./SecretSourceInput";
import { speechLanguageLabel as languageLabel } from "@t3tools/client-runtime/speech-model-search";
import { compareLanguageLabels } from "./SpeechLanguageSelect";
import { SettingsRow, SettingsSearchTarget, SettingsSection } from "./settingsLayout";
import { useOptionalSettingsScope } from "./SettingsScopeContext";
import {
  useScopedSettings,
  useScopedSettingsWriteAllowed,
  useUpdateScopedSettings,
} from "./useScopedSettings";

const isApiKey = Schema.is(CloudSpeechApiKey);

function PromachosVoiceSettingsContent() {
  const gt = useGT();
  const locale = useLocale();
  const messages = useMessages();
  const scope = useOptionalSettingsScope();
  const settings = useScopedSettings();
  const updateScopedSettings = useUpdateScopedSettings();
  const canWrite = useScopedSettingsWriteAllowed();

  const environment = scope?.environment ?? null;
  const connected = (scope?.connectedEnvironments.length ?? 0) > 0;
  const canUseReferences = useEnvironmentScope(
    environment?.environmentId ?? null,
    AuthProvidersManageScope,
  );
  const existingGemini = settings.cloudSpeechCredentials.gemini;
  const voiceSettings = settings.promachosVoice ?? DEFAULT_PROMACHOS_VOICE_SETTINGS;

  const sources =
    canUseReferences &&
    hasFeatureFlag(environment?.serverConfig, "secretProviders") &&
    environment?.serverConfig?.secretReferences
      ? configuredSecretSources(environment.serverConfig.settings?.secretProviders ?? {}, messages)
      : [];

  const existingReference =
    isSecretReference(existingGemini) && sources.some((s) => s.id === existingGemini.provider)
      ? existingGemini
      : null;

  const [sourceId, setSourceId] = useState<SecretProviderId | null>(
    existingReference?.provider ?? null,
  );
  const [keyDraft, setKeyDraft] = useState(existingReference?.reference ?? "");
  const [modelDraft, setModelDraft] = useState(voiceSettings.model);
  const [syncedModel, setSyncedModel] = useState(voiceSettings.model);

  if (syncedModel !== voiceSettings.model) {
    setSyncedModel(voiceSettings.model);
    setModelDraft(voiceSettings.model);
  }

  const isConfigured =
    isSecretReference(existingGemini) ||
    (typeof existingGemini === "string" && existingGemini.length > 0);
  const isLiteralConfigured = !isSecretReference(existingGemini) && isConfigured;

  const selectedSource = sources.find((s) => s.id === sourceId);
  const resolvedCredential: SettingsSecretValue | undefined =
    sourceId !== null
      ? selectedSource && secretRequestReference(selectedSource, keyDraft)
      : isApiKey(keyDraft.trim())
        ? keyDraft.trim()
        : undefined;

  const keyUnchanged =
    resolvedCredential !== undefined &&
    isSecretReference(resolvedCredential) &&
    existingReference?.provider === resolvedCredential.provider &&
    existingReference.reference === resolvedCredential.reference;

  const disabled = !connected || !canWrite;
  const canSaveKey = !disabled && resolvedCredential !== undefined && !keyUnchanged;

  const saveGeminiKey = () => {
    if (!canSaveKey || resolvedCredential === undefined) return;
    updateScopedSettings({
      cloudSpeechCredentials: { gemini: resolvedCredential },
    });
    if (!isSecretReference(resolvedCredential)) {
      setKeyDraft("");
    }
  };

  const clearGeminiKey = () => {
    if (disabled || !isConfigured) return;
    updateScopedSettings({
      cloudSpeechCredentials: { gemini: "" },
    });
    setSourceId(null);
    setKeyDraft("");
  };

  const commitModel = () => {
    if (disabled) return;
    const trimmed = modelDraft.trim() || DEFAULT_PROMACHOS_VOICE_MODEL;
    setModelDraft(trimmed);
    if (trimmed !== voiceSettings.model) {
      updateScopedSettings({ promachosVoice: { model: trimmed } });
    }
  };

  const languageCodes = PROMACHOS_VOICE_LANGUAGE_OPTIONS.filter((code) => code !== "auto");
  const sortedLanguages = languageCodes.toSorted((left, right) =>
    compareLanguageLabels(left, right, locale),
  );
  const currentLanguage = voiceSettings.language || "auto";
  const currentLanguageLabel =
    currentLanguage === "auto"
      ? gt({ context: "automatic language detection" })`Auto`
      : languageLabel(currentLanguage, locale);

  return (
    <SettingsSection id="promachos-voice-section" title={gt`Promachos voice calls`}>
      <SettingsSearchTarget id="promachos-voice-gemini-key">
        <SettingsRow
          serverScoped
          settingKeys={["cloudSpeechCredentials"]}
          title={gt`Gemini API key`}
          description={gt`Used for real-time two-way Gemini Live voice calls in Promachos chat. Stored redacted on the environment and never shared with batch dictation.`}
        >
          <div className="mt-2.5 flex flex-wrap items-start gap-2">
            {sources.length > 0 && (
              <SecretSourceSelect
                value={sourceId}
                sources={sources}
                label={gt`Gemini API key`}
                disabled={disabled}
                onValueChange={(next) => {
                  setSourceId(next);
                  setKeyDraft("");
                }}
              />
            )}
            <div className="min-w-0 flex-1">
              {sourceId !== null ? (
                <Input
                  key={sourceId}
                  id="promachos-voice-gemini-key-input"
                  aria-label={gt`Gemini API key reference`}
                  placeholder={selectedSource?.referencePlaceholder}
                  value={keyDraft}
                  disabled={disabled}
                  autoComplete="off"
                  spellCheck={false}
                  onChange={(event) => setKeyDraft(event.target.value)}
                  onKeyDown={(event) => {
                    if (event.key === "Enter") {
                      event.preventDefault();
                      saveGeminiKey();
                    }
                  }}
                />
              ) : (
                <SecretInput
                  id="promachos-voice-gemini-key-input"
                  aria-label={gt`Gemini API key`}
                  placeholder={gt`Enter Gemini API key`}
                  value={keyDraft}
                  configured={isLiteralConfigured}
                  disabled={disabled}
                  maxLength={4096}
                  onChange={(event) => setKeyDraft(event.target.value)}
                  onKeyDown={(event) => {
                    if (event.key === "Enter") {
                      event.preventDefault();
                      saveGeminiKey();
                    }
                  }}
                />
              )}
              {keyDraft.trim().length > 0 && resolvedCredential === undefined ? (
                <p className="mt-1 text-xs text-muted-foreground">
                  {selectedSource?.invalidReferenceMessage ??
                    gt`Enter an API key, not a URL or secret reference.`}
                </p>
              ) : null}
            </div>
            <div className="flex shrink-0 items-center gap-1.5">
              <Button
                type="button"
                size="sm"
                variant="outline"
                disabled={!canSaveKey}
                onClick={saveGeminiKey}
              >
                <T context="verb">Save</T>
              </Button>
              {isConfigured ? (
                <Button
                  type="button"
                  size="sm"
                  variant="ghost"
                  disabled={disabled}
                  onClick={clearGeminiKey}
                >
                  <T>Clear</T>
                </Button>
              ) : null}
            </div>
          </div>
        </SettingsRow>
      </SettingsSearchTarget>

      <SettingsSearchTarget id="promachos-voice-defaults">
        <SettingsRow
          serverScoped
          settingKeys={["promachosVoice"]}
          title={gt`Live model`}
          description={gt`Gemini Live model ID used when starting a Promachos voice call.`}
          control={
            <Input
              aria-label={gt`Promachos Live model`}
              value={modelDraft}
              placeholder={DEFAULT_PROMACHOS_VOICE_MODEL}
              disabled={disabled}
              className="w-56"
              onChange={(event) => setModelDraft(event.target.value)}
              onBlur={commitModel}
              onKeyDown={(event) => {
                if (event.key === "Enter") {
                  event.preventDefault();
                  commitModel();
                }
              }}
            />
          }
        />

        <SettingsRow
          serverScoped
          settingKeys={["promachosVoice"]}
          title={gt`Voice`}
          description={gt`Default Gemini Live voice for Promachos calls.`}
          control={
            <Select
              value={voiceSettings.voice}
              disabled={disabled}
              onValueChange={(value) => {
                if (value && value !== voiceSettings.voice) {
                  updateScopedSettings({ promachosVoice: { voice: value } });
                }
              }}
            >
              <SelectTrigger size="sm" aria-label={gt`Promachos voice`} className="w-40">
                <SelectValue>{voiceSettings.voice}</SelectValue>
              </SelectTrigger>
              <SelectPopup align="end" alignItemWithTrigger={false}>
                {PROMACHOS_VOICE_PRESET_VOICES.map((voice) => (
                  <SelectItem key={voice} value={voice}>
                    {voice}
                  </SelectItem>
                ))}
              </SelectPopup>
            </Select>
          }
        />

        <SettingsRow
          serverScoped
          settingKeys={["promachosVoice"]}
          title={gt`Playback speed`}
          description={gt`Pitch-preserving speech speed during live calls (0.75x to 2x).`}
          control={
            <Select
              value={String(voiceSettings.speed)}
              disabled={disabled}
              onValueChange={(value) => {
                const parsed = Number(value);
                if (Number.isFinite(parsed) && parsed !== voiceSettings.speed) {
                  updateScopedSettings({ promachosVoice: { speed: parsed } });
                }
              }}
            >
              <SelectTrigger size="sm" aria-label={gt`Promachos voice speed`} className="w-28">
                <SelectValue>{formatVoiceSpeedLabel(voiceSettings.speed)}</SelectValue>
              </SelectTrigger>
              <SelectPopup align="end" alignItemWithTrigger={false}>
                {PROMACHOS_VOICE_SPEED_OPTIONS.map((speed) => (
                  <SelectItem key={speed} value={String(speed)}>
                    {formatVoiceSpeedLabel(speed)}
                  </SelectItem>
                ))}
              </SelectPopup>
            </Select>
          }
        />

        <SettingsRow
          serverScoped
          settingKeys={["promachosVoice"]}
          title={gt`Language`}
          description={gt`Preferred spoken language for Promachos voice calls.`}
          control={
            <Select
              value={currentLanguage}
              disabled={disabled}
              onValueChange={(value) => {
                if (value && value !== currentLanguage) {
                  updateScopedSettings({ promachosVoice: { language: value } });
                }
              }}
            >
              <SelectTrigger size="sm" aria-label={gt`Promachos voice language`} className="w-44">
                <SelectValue>{currentLanguageLabel}</SelectValue>
              </SelectTrigger>
              <SelectPopup align="end" alignItemWithTrigger={false}>
                <SelectItem value="auto">
                  {gt({ context: "automatic language detection" })`Auto`}
                </SelectItem>
                {currentLanguage !== "auto" &&
                !sortedLanguages.includes(currentLanguage as (typeof sortedLanguages)[number]) ? (
                  <SelectItem value={currentLanguage}>{currentLanguageLabel}</SelectItem>
                ) : null}
                {sortedLanguages.map((code) => (
                  <SelectItem key={code} value={code}>
                    {languageLabel(code, locale)}
                  </SelectItem>
                ))}
              </SelectPopup>
            </Select>
          }
        />
      </SettingsSearchTarget>
    </SettingsSection>
  );
}

export function PromachosVoiceSettingsSection() {
  const scope = useOptionalSettingsScope();
  if (scope === null) return null;
  return <PromachosVoiceSettingsContent />;
}
