import { useId } from "react";
import { View } from "react-native";
import Svg, { Defs, LinearGradient, Rect, Stop } from "react-native-svg";

// oxlint-disable-next-line t3code/no-mobile-uniwind-theme-escape-hatches -- react-native-svg LinearGradient Stop requires a resolved theme color string.
import { useUniwindTheme } from "../../lib/useUniwindTheme";

const TOP_STOPS = [
  { offset: "0%", opacity: 1 },
  { offset: "68%", opacity: 0.92 },
  { offset: "86%", opacity: 0.45 },
  { offset: "100%", opacity: 0 },
] as const;

const BOTTOM_STOPS = [
  { offset: "0%", opacity: 0 },
  { offset: "22%", opacity: 0.45 },
  { offset: "45%", opacity: 0.88 },
  { offset: "100%", opacity: 1 },
] as const;

/**
 * Non-interactive vertical gradient overlay that softly fades scrolling Promachos content into the
 * screen surface behind floating glass chrome (header, composer pill, or tab bar).
 */
export function PromachosScrollEdgeFade(props: {
  readonly edge: "top" | "bottom";
  readonly height: number;
  readonly surface?: "screen" | "drawer" | "sheet-solid";
  readonly offset?: number;
}) {
  const theme = useUniwindTheme();
  const gradientId = `promachos-scroll-edge-fade-${useId().replaceAll(":", "")}`;
  if (props.height <= 0) return null;
  const color = String(
    theme[
      props.surface === "drawer"
        ? "--color-drawer"
        : props.surface === "sheet-solid"
          ? "--color-sheet-solid"
          : "--color-screen"
    ],
  );
  const offset = props.offset ?? 0;
  const stops = props.edge === "top" ? TOP_STOPS : BOTTOM_STOPS;
  return (
    <View
      pointerEvents="none"
      accessibilityElementsHidden
      importantForAccessibility="no-hide-descendants"
      style={{
        position: "absolute",
        left: 0,
        right: 0,
        ...(props.edge === "top" ? { top: offset } : { bottom: offset }),
        height: props.height,
      }}
    >
      <Svg width="100%" height="100%">
        <Defs>
          <LinearGradient id={gradientId} x1="0%" x2="0%" y1="0%" y2="100%">
            {stops.map((stop) => (
              <Stop
                key={stop.offset}
                offset={stop.offset}
                stopColor={color}
                stopOpacity={stop.opacity}
              />
            ))}
          </LinearGradient>
        </Defs>
        <Rect width="100%" height="100%" fill={`url(#${gradientId})`} />
      </Svg>
    </View>
  );
}
