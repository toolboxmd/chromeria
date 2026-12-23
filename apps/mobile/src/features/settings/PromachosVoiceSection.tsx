import {
  configuredSecretSources,
  secretRequestReference,
} from "@t3tools/client-runtime/secret-request";
import { hasFeatureFlag } from "@t3tools/client-runtime/state/server";
import { AuthProvidersManageScope, AuthSettingsWriteScope } from "@t3tools/contracts/auth";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import {
  DEFAULT_PROMACHOS_VOICE_SETTINGS,
  type PromachosVoiceSettingsPatch,
} from "@t3tools/contracts/promachosVoice";
import type { SecretProviderId } from "@t3tools/contracts/secretReference";
import {
  isSecretReference,
  type SettingsSecretValue,
} from "@t3tools/contracts/settingsSecretValue";
import { useGT, useMessages } from "gt-react-native";
import { useState } from "react";
import { ScrollView, TextInput, View } from "react-native";

import { AppText as Text } from "../../components/ui/AppText";
import { Button } from "../../components/ui/Button";
import { Chip } from "../../components/ui/Chip";
import * as Dialog from "../../components/ui/Dialog";
import { ListActionRow } from "../../components/ui/ListActionRow";
import { ListChoiceRow } from "../../components/ui/ListChoiceRow";
import { ListSection } from "../../components/ui/ListSection";
import { Sheet } from "../../components/ui/Sheet";
import { useFormattingLocale } from "../../i18n/formattingLocale";
import { useEnvironments } from "../../state/environments";
import { serverEnvironment } from "../../state/server";
import { useEnvironmentScope } from "../../state/session";
import { useAtomCommand } from "../../state/use-atom-command";
import { usePromachosHome } from "../promachos/promachosHome";
import {
  PROMACHOS_VOICE_CHOICES,
  PROMACHOS_VOICE_LANGUAGE_OPTIONS,
  PROMACHOS_VOICE_SPEED_OPTIONS,
  formatVoiceSpeed,
  hasConfiguredGeminiVoiceKey,
  languageDisplayName,
} from "../promachos/voice/promachosVoiceOptions";

type ActiveSheet = "environment" | "key" | "model" | "voice" | "speed" | "language" | null;

export function PromachosVoiceSection() {
  const gt = useGT();
  const messages = useMessages();
  const formattingLocale = useFormattingLocale();
  const { environments } = useEnvironments();
  const { start: promachosHome } = usePromachosHome();
  const updateSettings = useAtomCommand(serverEnvironment.updateSettings, {
    label: "promachos voice settings update",
    reportFailure: true,
  });

  const [selectedEnvironmentId, setSelectedEnvironmentId] = useState<EnvironmentId | null>(null);
  const targetEnvironment =
    environments.find((env) => env.environmentId === selectedEnvironmentId) ??
    environments.find((env) => env.environmentId === promachosHome?.environmentId) ??
    environments.find((env) => env.connection.phase === "connected") ??
    environments[0] ??
    null;

  const targetId = targetEnvironment?.environmentId ?? null;
  const canManage = useEnvironmentScope(targetId, AuthSettingsWriteScope);
  const canUseReferences = useEnvironmentScope(targetId, AuthProvidersManageScope);
  const serverSettings = targetEnvironment?.serverConfig?.settings;
  const voiceSettings = serverSettings?.promachosVoice ?? DEFAULT_PROMACHOS_VOICE_SETTINGS;
  const storedGeminiKey = serverSettings?.cloudSpeechCredentials?.gemini;
  const hasGeminiKey = hasConfiguredGeminiVoiceKey(storedGeminiKey);

  const sources =
    canUseReferences &&
    hasFeatureFlag(targetEnvironment?.serverConfig, "secretProviders") &&
    targetEnvironment?.serverConfig?.secretReferences
      ? configuredSecretSources(targetEnvironment.serverConfig.settings.secretProviders, messages)
      : [];

  const [sheet, setSheet] = useState<ActiveSheet>(null);
  const [saving, setSaving] = useState(false);
  const [modelDraft, setModelDraft] = useState("");
  const [keyDraft, setKeyDraft] = useState("");
  const [sourceId, setSourceId] = useState<SecretProviderId | null>(null);

  if (!targetEnvironment) return null;

  const selectedSource = sources.find((candidate) => candidate.id === sourceId);
  const keyCredential: SettingsSecretValue | undefined =
    sourceId !== null
      ? selectedSource && secretRequestReference(selectedSource, keyDraft)
      : keyDraft.trim().length > 0
        ? keyDraft.trim()
        : undefined;

  const patchPromachosVoice = async (patch: PromachosVoiceSettingsPatch) => {
    if (!targetId || !canManage || saving) return;
    setSaving(true);
    try {
      const result = await updateSettings({
        environmentId: targetId,
        input: { patch: { promachosVoice: patch } },
      });
      setSaving(false);
      if (result._tag === "Failure") {
        Dialog.alert(
          gt`Could not save Promachos voice settings`,
          gt`Check the environment connection and your settings permissions.`,
        );
      }
    } catch {
      setSaving(false);
      Dialog.alert(
        gt`Could not save Promachos voice settings`,
        gt`Check the environment connection and your settings permissions.`,
      );
    }
  };

  const saveGeminiKey = async (value: SettingsSecretValue) => {
    if (!targetId || !canManage || saving) return;
    setSaving(true);
    try {
      const result = await updateSettings({
        environmentId: targetId,
        input: { patch: { cloudSpeechCredentials: { gemini: value } } },
      });
      setSaving(false);
      if (result._tag === "Failure") {
        Dialog.alert(
          gt`Could not update Gemini API key`,
          gt`Check the environment connection and your settings permissions.`,
        );
        return;
      }
      setKeyDraft("");
      setSheet(null);
    } catch {
      setSaving(false);
      Dialog.alert(
        gt`Could not update Gemini API key`,
        gt`Check the environment connection and your settings permissions.`,
      );
    }
  };

  const openKeySheet = () => {
    const ref =
      isSecretReference(storedGeminiKey) &&
      sources.some((candidate) => candidate.id === storedGeminiKey.provider)
        ? storedGeminiKey
        : null;
    setSourceId(ref?.provider ?? null);
    setKeyDraft(ref?.reference ?? "");
    setSheet("key");
  };

  const openModelSheet = () => {
    setModelDraft(voiceSettings.model);
    setSheet("model");
  };

  return (
    <>
      <ListSection
        title={gt`Promachos voice calls`}
        footer={gt`Real-time two-way voice calls in Promachos mode use the Gemini Live API key stored on the selected environment.`}
      >
        {environments.length > 1 ? (
          <ListActionRow
            label={gt`Environment`}
            detail={targetEnvironment.label}
            onPress={() => setSheet("environment")}
          />
        ) : null}
        <ListActionRow
          label={gt`Gemini API key`}
          detail={
            hasGeminiKey
              ? isSecretReference(storedGeminiKey)
                ? gt`Secret reference`
                : gt`Saved`
              : gt`Not set`
          }
          disabled={!canManage}
          onPress={openKeySheet}
        />
        <ListActionRow
          label={gt`Live model`}
          detail={voiceSettings.model}
          disabled={!canManage}
          onPress={openModelSheet}
        />
        <ListActionRow
          label={gt({ context: "Promachos voice call speaker voice" })`Voice`}
          detail={voiceSettings.voice}
          disabled={!canManage}
          onPress={() => setSheet("voice")}
        />
        <ListActionRow
          label={gt`Playback speed`}
          detail={gt`${{ speed: formatVoiceSpeed(voiceSettings.speed, formattingLocale) }}×`}
          disabled={!canManage}
          onPress={() => setSheet("speed")}
        />
        <ListActionRow
          label={gt`Language`}
          detail={languageDisplayName(voiceSettings.language, gt`Auto`)}
          disabled={!canManage}
          onPress={() => setSheet("language")}
        />
      </ListSection>

      {sheet !== null ? (
        <Sheet
          title={
            sheet === "environment"
              ? gt`Environment`
              : sheet === "key"
                ? gt`Gemini API key`
                : sheet === "model"
                  ? gt`Live model`
                  : sheet === "voice"
                    ? gt({ context: "Promachos voice call speaker voice" })`Voice`
                    : sheet === "speed"
                      ? gt`Playback speed`
                      : gt`Language`
          }
          onClose={() => setSheet(null)}
        >
          <ScrollView
            contentInsetAdjustmentBehavior="automatic"
            contentContainerClassName="gap-3 px-5 pt-2 pb-8"
          >
            {sheet === "environment" ? (
              <ListSection>
                {environments.map((environment, index) => (
                  <ListChoiceRow
                    key={environment.environmentId}
                    label={environment.label}
                    selected={environment.environmentId === targetEnvironment.environmentId}
                    separated={index > 0}
                    onPress={() => {
                      setSelectedEnvironmentId(environment.environmentId);
                      setSheet(null);
                    }}
                  />
                ))}
              </ListSection>
            ) : sheet === "key" ? (
              <ListSection
                footer={
                  keyDraft.length > 0 && !keyCredential
                    ? (selectedSource?.invalidReferenceMessage ?? gt`Enter a valid API key.`)
                    : gt`Saved encrypted on ${{ environment: targetEnvironment.label }}. Used only for Promachos real-time voice calls.`
                }
              >
                <View className="gap-3 p-4">
                  {sources.length > 0 ? (
                    <View className="flex-row flex-wrap gap-2">
                      <Chip
                        label={gt({ context: "enter the secret value directly" })`Value`}
                        size="small"
                        selected={sourceId === null}
                        disabled={saving}
                        onPress={() => {
                          setKeyDraft("");
                          setSourceId(null);
                        }}
                      />
                      {sources.map((candidate) => (
                        <Chip
                          key={candidate.id}
                          label={candidate.label}
                          size="small"
                          selected={sourceId === candidate.id}
                          disabled={saving}
                          onPress={() => {
                            setKeyDraft("");
                            setSourceId(candidate.id);
                          }}
                        />
                      ))}
                    </View>
                  ) : null}
                  <TextInput
                    key={sourceId ?? "literal"}
                    accessibilityLabel={gt`Gemini API key`}
                    placeholder={
                      selectedSource?.referencePlaceholder ??
                      (hasGeminiKey ? gt`Saved key · enter a new one to replace` : gt`API key`)
                    }
                    secureTextEntry={sourceId === null}
                    autoCapitalize="none"
                    autoCorrect={false}
                    autoComplete="off"
                    textContentType="none"
                    importantForAutofill="no"
                    maxLength={4096}
                    editable={!saving}
                    value={keyDraft}
                    onChangeText={setKeyDraft}
                    className="rounded-lg border border-border-subtle px-3 py-2 text-foreground"
                  />
                  <Button
                    label={saving ? gt`Saving…` : gt`Save key`}
                    size="compact"
                    disabled={saving || keyCredential === undefined}
                    onPress={() => {
                      if (keyCredential !== undefined) void saveGeminiKey(keyCredential);
                    }}
                  />
                  {hasGeminiKey ? (
                    <Button
                      label={gt`Remove API key`}
                      size="compact"
                      disabled={saving}
                      onPress={() =>
                        Dialog.confirm({
                          title: gt`Remove Gemini API key?`,
                          message: gt`Promachos voice calls on ${{ environment: targetEnvironment.label }} will be disabled until a new key is added.`,
                          confirmText: gt`Remove key`,
                          destructive: true,
                          onConfirm: () => void saveGeminiKey(""),
                        })
                      }
                    />
                  ) : null}
                </View>
              </ListSection>
            ) : sheet === "model" ? (
              <ListSection
                footer={gt`Default is ${{ model: DEFAULT_PROMACHOS_VOICE_SETTINGS.model }}.`}
              >
                <View className="gap-3 p-4">
                  <TextInput
                    accessibilityLabel={gt`Live model`}
                    placeholder={DEFAULT_PROMACHOS_VOICE_SETTINGS.model}
                    autoCapitalize="none"
                    autoCorrect={false}
                    editable={!saving}
                    value={modelDraft}
                    onChangeText={setModelDraft}
                    className="rounded-lg border border-border-subtle px-3 py-2 text-foreground"
                  />
                  <Button
                    label={saving ? gt`Saving…` : gt`Save model`}
                    size="compact"
                    disabled={saving || modelDraft.trim().length === 0}
                    onPress={() => {
                      const trimmed = modelDraft.trim();
                      if (!trimmed) return;
                      void patchPromachosVoice({ model: trimmed }).then(() => setSheet(null));
                    }}
                  />
                </View>
              </ListSection>
            ) : sheet === "voice" ? (
              <ListSection>
                {PROMACHOS_VOICE_CHOICES.map((voice, index) => (
                  <ListChoiceRow
                    key={voice}
                    label={voice}
                    selected={voiceSettings.voice === voice}
                    separated={index > 0}
                    disabled={saving}
                    onPress={() => {
                      void patchPromachosVoice({ voice }).then(() => setSheet(null));
                    }}
                  />
                ))}
              </ListSection>
            ) : sheet === "speed" ? (
              <ListSection>
                {PROMACHOS_VOICE_SPEED_OPTIONS.map((speed, index) => (
                  <ListChoiceRow
                    key={speed}
                    label={gt`${{ speed: formatVoiceSpeed(speed, formattingLocale) }}×`}
                    selected={voiceSettings.speed === speed}
                    separated={index > 0}
                    disabled={saving}
                    onPress={() => {
                      void patchPromachosVoice({ speed }).then(() => setSheet(null));
                    }}
                  />
                ))}
              </ListSection>
            ) : (
              <ListSection>
                {PROMACHOS_VOICE_LANGUAGE_OPTIONS.map((item, index) => (
                  <ListChoiceRow
                    key={item.code}
                    label={item.code === "auto" ? gt`Auto` : item.nativeName}
                    selected={voiceSettings.language === item.code}
                    separated={index > 0}
                    disabled={saving}
                    onPress={() => {
                      void patchPromachosVoice({ language: item.code }).then(() => setSheet(null));
                    }}
                  />
                ))}
              </ListSection>
            )}
            {!canManage ? (
              <Text className="px-2 text-sm text-foreground-muted">
                {gt`Ask an environment administrator to update Promachos voice call settings.`}
              </Text>
            ) : null}
          </ScrollView>
        </Sheet>
      ) : null}
    </>
  );
}
