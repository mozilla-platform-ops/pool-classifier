import { bindChartMark, hideChartTooltip, leaveChartTooltip, showChartTooltip } from "./chart-tooltip.js";

const weekdays = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"];
const integer = new Intl.NumberFormat();

export function createStartLagInspection({ chart, heatmap, formatTime, formatLag, setHighlight, clearHighlight }) {
    const guide = document.createElementNS("http://www.w3.org/2000/svg", "line");
    guide.classList.add("lag-inspection-guide");
    guide.setAttribute("aria-hidden", "true");
    guide.setAttribute("y1", "18");
    let buckets = [];
    let positions = [];
    let focusedIndex = null;
    let heatmapCells = [];

    function inspect(index, pointerY, announce = false) {
        const bucket = buckets[index];
        const { x, barTop, points } = positions[index];
        let y = points.at(-1) ?? barTop;
        if (pointerY !== undefined && points.length) {
            y = points.reduce((closest, candidate) => Math.abs(candidate - pointerY) < Math.abs(closest - pointerY) ? candidate : closest);
        }
        const matrix = chart.getScreenCTM();
        const where = matrix && new DOMPoint(x, y).matrixTransform(matrix);
        showChartTooltip(chart, {
            heading: formatTime(bucket.start_at),
            rows: [
                { label: "p50", value: formatLag(bucket.p50_seconds) },
                { label: "p95", value: formatLag(bucket.p95_seconds) },
                { label: "Samples", value: integer.format(bucket.sample_count) },
            ],
            note: bucket.sufficient_samples ? "" : "Insufficient samples for this hour",
            key: `${index}:${pointerY === undefined ? 'keyboard' : 'pointer'}`,
            point: where ? { clientX: where.x, clientY: where.y } : undefined,
            announce,
            onHide() { focusedIndex = null; guide.remove(); clearHighlight(); },
        });
        if (focusedIndex === index) return;
        focusedIndex = index;
        const date = new Date(bucket.start_at);
        clearHighlight();
        setHighlight(`${(date.getUTCDay() + 6) % 7}-${date.getUTCHours()}`);
        guide.setAttribute("x1", x);
        guide.setAttribute("x2", x);
        guide.setAttribute("y2", chart.viewBox.baseVal.height - 20);
        chart.append(guide);
    }

    function pointAt(event) {
        const matrix = chart.getScreenCTM();
        if (!matrix || !positions.length) return;
        const { x, y } = new DOMPoint(event.clientX, event.clientY).matrixTransform(matrix.inverse());
        const last = positions.length - 1;
        const firstX = positions[0].x;
        const index = last ? Math.round(last * (x - firstX) / (positions[last].x - firstX)) : 0;
        inspect(Math.max(0, Math.min(last, index)), y);
    }

    chart.addEventListener("pointermove", event => { if (event.pointerType !== "touch") pointAt(event); });
    chart.addEventListener("pointerup", event => { if (event.pointerType === "touch") pointAt(event); });
    chart.addEventListener("pointerleave", event => { if (event.pointerType !== "touch") leaveChartTooltip(chart); });
    chart.addEventListener("blur", () => hideChartTooltip(chart));
    chart.addEventListener("keydown", event => {
        if (!buckets.length || !["ArrowLeft", "ArrowRight", "Home", "End"].includes(event.key)) return;
        event.preventDefault();
        const last = buckets.length - 1;
        const next = { Home: 0, End: last, ArrowLeft: (focusedIndex ?? last + 1) - 1, ArrowRight: (focusedIndex ?? -1) + 1 };
        inspect(Math.max(0, Math.min(last, next[event.key])), undefined, true);
    });

    heatmap.addEventListener("keydown", event => {
        const index = heatmapCells.indexOf(event.target);
        const offsets = { ArrowLeft: -1, ArrowRight: 1, ArrowUp: -24, ArrowDown: 24 };
        if (index < 0 || !Object.hasOwn(offsets, event.key)) return;
        event.preventDefault();
        const next = Math.max(0, Math.min(heatmapCells.length - 1, index + offsets[event.key]));
        heatmapCells[next].focus();
    });

    return {
        updateChart(data) {
            hideChartTooltip(chart);
            const usable = data.buckets.filter(bucket => bucket.sufficient_samples);
            buckets = usable.length ? data.buckets.slice(data.buckets.indexOf(usable[0]), data.buckets.indexOf(usable.at(-1)) + 1) : [];
            positions = [...chart.querySelectorAll("rect.lag-point")].map(bar => ({
                x: Number(bar.getAttribute("x")) + Number(bar.getAttribute("width")) / 2,
                barTop: Number(bar.getAttribute("y")),
                points: [],
            }));
            for (const point of chart.querySelectorAll("circle[data-lag-bucket]")) {
                positions[Number(point.dataset.lagBucket)].points.push(Number(point.getAttribute("cy")));
            }
            if (positions.length) chart.setAttribute("tabindex", "0");
            else chart.removeAttribute("tabindex");
            chart.querySelectorAll(".lag-point title").forEach(title => title.remove());
        },
        updateHeatmap(data) {
            const previous = heatmapCells;
            heatmapCells = [...heatmap.querySelectorAll(".lag-hm-cell")];
            if (previous[0] === heatmapCells[0]) return;
            previous.forEach(hideChartTooltip);
            const byKey = new Map(data.heatmap.map(cell => [`${cell.weekday}-${cell.hour}`, cell]));
            heatmapCells.forEach((mark, index) => {
                const key = mark.dataset.lagKey;
                const cell = byKey.get(key);
                const heading = `${weekdays[cell.weekday]} ${String(cell.hour).padStart(2, "0")}:00 UTC`;
                mark.tabIndex = index === 0 ? 0 : -1;
                mark.setAttribute("role", "img");
                mark.setAttribute("aria-label", heading);
                mark.addEventListener("focus", () => {
                    for (const cellMark of heatmapCells) cellMark.tabIndex = cellMark === mark ? 0 : -1;
                });
                bindChartMark(mark, () => ({
                    heading,
                    rows: [
                        { label: "p95", value: formatLag(cell.p95_seconds) },
                        { label: "Samples", value: integer.format(cell.sample_count) },
                        ...(cell.sufficient_samples ? [{ label: "Within SLO", value: `${cell.started_within_slo_pct}%` }] : []),
                    ],
                    note: cell.sufficient_samples ? "" : `Insufficient samples (need ${data.min_samples})`,
                    onShow() { clearHighlight(); setHighlight(key); },
                    onHide: clearHighlight,
                }));
            });
        },
    };
}
