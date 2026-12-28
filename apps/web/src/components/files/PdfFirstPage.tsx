import { useEffect, useRef, useState, type ReactNode } from "react";

import { openPdf } from "./pdfDocument";
import { readBoundedDocument } from "./readBoundedDocument";

const THUMBNAIL_MAX_BYTES = 20 * 1024 * 1024;

/** Page one of a PDF painted once at `width`, with the viewer's pdf.js setup. */
export default function PdfFirstPage(props: {
  src: string;
  width: number;
  sizeBytes?: number | undefined;
  fallback: ReactNode;
}) {
  const canvas = useRef<HTMLCanvasElement>(null);
  const [failed, setFailed] = useState(false);
  const { src, width, sizeBytes } = props;
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- owns the fetch and pdf.js document for one painted thumbnail, cancelled on unmount or a new source
  useEffect(() => {
    const controller = new AbortController();
    let task: ReturnType<typeof openPdf> | undefined;
    void readBoundedDocument(src, controller.signal, THUMBNAIL_MAX_BYTES, { sizeBytes })
      .then(async (bytes) => {
        controller.signal.throwIfAborted();
        task = openPdf(bytes);
        const document = await task.promise;
        const page = await document.getPage(1);
        controller.signal.throwIfAborted();
        const natural = page.getViewport({ scale: 1 });
        const viewport = page.getViewport({ scale: width / natural.width });
        const ratio = Math.min(2, window.devicePixelRatio || 1);
        const element = canvas.current;
        if (!element) return;
        element.width = Math.ceil(viewport.width * ratio);
        element.height = Math.ceil(viewport.height * ratio);
        await page.render({
          canvas: element,
          viewport,
          transform: [ratio, 0, 0, ratio, 0, 0],
          background: "white",
        }).promise;
        page.cleanup();
      })
      .catch(() => {
        if (!controller.signal.aborted) setFailed(true);
      });
    return () => {
      controller.abort();
      void task?.destroy();
    };
  }, [src, width, sizeBytes]);
  if (failed) return props.fallback;
  return <canvas ref={canvas} aria-hidden className="block w-full bg-white" />;
}
