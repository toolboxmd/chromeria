import { expect, it, vi } from "vite-plus/test";
import { chooseRecordingMicrophone } from "./browserMicrophones";
import type { MicrophoneEntry } from "./microphoneOrder";

const settings = vi.hoisted(() => ({ get: vi.fn(), hydrated: vi.fn(), update: vi.fn() }));
vi.mock("../hooks/useSettings", () => ({
  getClientSettings: settings.get,
  isClientSettingsHydrated: settings.hydrated,
  updateClientSettings: settings.update,
}));

const device = (deviceId: string): MicrophoneEntry => ({
  kind: "device",
  deviceId,
  label: deviceId,
});
const systemDefault: MicrophoneEntry = { kind: "default" };

function setup(order: ReadonlyArray<MicrophoneEntry>, hydrated = true) {
  settings.get.mockReturnValue({ voiceMicrophone: "", voiceMicrophones: order });
  settings.hydrated.mockReturnValue(hydrated);
  const saved = Promise.withResolvers<unknown>();
  settings.update.mockReset().mockImplementation(saved.resolve);
  const scan = Promise.withResolvers<MediaDeviceInfo[]>();
  const navigator = vi.spyOn(globalThis, "navigator", "get").mockReturnValue({
    mediaDevices: { enumerateDevices: () => scan.promise },
  } as unknown as Navigator);
  return {
    saved: saved.promise,
    connect: (deviceId: string) =>
      scan.resolve([{ deviceId, label: deviceId, kind: "audioinput" } as MediaDeviceInfo]),
    [Symbol.dispose]: () => navigator.mockRestore(),
  };
}

it.each([
  { order: [systemDefault, device("desk")], chosen: "" },
  { order: [device("desk"), systemDefault], chosen: "desk" },
])("chooses $chosen before discovery ends and still remembers new devices", async (row) => {
  using microphones = setup(row.order);
  expect(await chooseRecordingMicrophone()).toBe(row.chosen);
  microphones.connect("usb");
  expect(await microphones.saved).toMatchObject({
    voiceMicrophones: expect.arrayContaining([device("usb")]),
  });
});

it.each([
  { name: "several named microphones come first", hydrated: true },
  { name: "settings are not loaded", hydrated: false },
])("waits for discovery while $name", async ({ hydrated }) => {
  using microphones = setup([device("desk"), device("usb"), systemDefault], hydrated);
  const choice = chooseRecordingMicrophone();
  microphones.connect("usb");
  expect(await choice).toBe("usb");
});
