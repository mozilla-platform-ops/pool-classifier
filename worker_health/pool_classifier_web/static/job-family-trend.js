import { hideChartTooltip, leaveChartTooltip, showChartTooltip } from "./chart-tooltip.js";

const secondaryColors = ["#8896a5", "#ad9cc7", "#79aaa0", "#738fb5", "#bdc6ce"];

const number = new Intl.NumberFormat(undefined, { maximumFractionDigits: 2 });
const timeLabel = new Intl.DateTimeFormat(undefined, {
    hour: "2-digit", minute: "2-digit", hourCycle: "h23", timeZone: "UTC",
});
const dateLabel = new Intl.DateTimeFormat(undefined, {
    month: "short", day: "numeric", hour: "2-digit", minute: "2-digit", hourCycle: "h23", timeZone: "UTC",
});
const dayLabel = new Intl.DateTimeFormat(undefined, { month: "short", day: "numeric", timeZone: "UTC" });

export function createJobFamilyTrend(root) {
    root.className = "job-family-trend";
    root.innerHTML = `
        <div class="job-family-trend-heading">
            <h3>Average workers occupied</h3>
            <span class="gen" data-bucket-size></span>
        </div>
        <canvas tabindex="0" aria-label="Worker activity by suite. Use the arrow keys to inspect time buckets."
            aria-describedby="job-family-trend-coverage"></canvas>
        <ul class="job-family-trend-legend" aria-label="Suites shown in the chart"></ul>
        <p class="gen" id="job-family-trend-coverage">Runs appear after finishing. Dashed lines and open dots indicate incomplete collection coverage.</p>`;
    const canvas = root.querySelector("canvas");
    const context = canvas.getContext("2d");
    if (!context) return null;
    const legend = root.querySelector("ul");
    const sizeLabel = root.querySelector("[data-bucket-size]");
    let trend;
    let suites = [];
    let visibleSuites = [];
    let selected;
    let focusedBin = null;
    let axis = null;
    const theme = getComputedStyle(root);
    const accent = theme.getPropertyValue("--dashboard-accent").trim() || "#8bc9fa";
    const axisColor = theme.getPropertyValue("--dashboard-axis").trim() || "#c5d0d8";
    const gridColor = theme.getPropertyValue("--dashboard-grid").trim() || "#30363e";
    const colorOf = suite => suite === selected ? accent : secondaryColors[visibleSuites.indexOf(suite)];

    function inspect(index, point, announce = false) {
        if (index !== focusedBin) {
            focusedBin = index;
            draw();
        }
        const bucket = trend.buckets[index];
        const start = new Date(bucket.start_at);
        const end = new Date(start.getTime() + trend.bucket_seconds * 1000);
        const rows = visibleSuites.map(label => {
            const seconds = bucket.worker_seconds[label] ?? 0;
            const value = bucket.covered || seconds > 0 ? number.format(seconds / trend.bucket_seconds) : "—";
            return { label, value, current: label === selected };
        });
        const rect = canvas.getBoundingClientRect();
        const canvasTop = rect.top + canvas.clientTop;
        const positions = [selected, ...visibleSuites.filter(suite => suite !== selected)]
            .map(suite => axis.seriesY(bucket, suite)).filter(y => y !== null);
        let bucketY = positions[0] ?? axis.bottom;
        if (point && positions.length) {
            const pointerY = point.clientY - canvasTop;
            bucketY = positions.reduce((closest, y) => Math.abs(y - pointerY) < Math.abs(closest - pointerY) ? y : closest);
        }
        showChartTooltip(canvas, {
            heading: `${dateLabel.format(start)}–${dateLabel.format(end)} UTC`,
            rows,
            note: bucket.covered ? "" : "Incomplete collection coverage",
            point: { clientX: rect.left + canvas.clientLeft + axis.x(index), clientY: canvasTop + bucketY },
            key: `${index}:${point ? 'pointer' : 'keyboard'}`,
            announce,
            onHide() { focusedBin = null; draw(); },
        });
    }

    function draw() {
        if (!trend || root.hidden) return;
        const width = canvas.clientWidth;
        const height = canvas.clientHeight;
        if (!width || !height) return;
        const ratio = window.devicePixelRatio || 1;
        canvas.width = Math.round(width * ratio);
        canvas.height = Math.round(height * ratio);
        context.scale(ratio, ratio);
        const { buckets, bucket_seconds: bucketSeconds } = trend;
        const left = 38;
        const right = width - 18;
        const top = 12;
        const bottom = height - 27;
        const bucketWidth = (right - left) / buckets.length;
        const x = index => left + (index + .5) * bucketWidth;
        const peak = Math.max(1, trend.scale_peak_workers);
        const magnitude = 10 ** Math.floor(Math.log10(peak / 4));
        const step = magnitude * [1, 2, 2.5, 5, 10].find(factor => factor * magnitude >= peak / 4);
        const ceiling = step * Math.ceil(peak / step);
        const y = workers => bottom - workers * (bottom - top) / ceiling;
        const seriesY = (bucket, suite) => {
            const seconds = bucket.worker_seconds[suite] ?? 0;
            return bucket.covered || seconds > 0 ? y(seconds / bucketSeconds) : null;
        };
        axis = { left, bucketWidth, bottom, x, seriesY };
        const narrow = width < 520;

        context.font = "12px monospace";
        context.textBaseline = "middle";
        context.textAlign = "right";
        context.fillStyle = axisColor;
        context.strokeStyle = gridColor;
        context.lineWidth = 1;
        for (let tick = 0; tick <= Math.round(ceiling / step); tick++) {
            const value = tick * step;
            const position = y(value);
            context.fillText(number.format(value), left - 6, position);
            context.beginPath();
            context.moveTo(left, position);
            context.lineTo(right, position);
            context.stroke();
        }

        context.textBaseline = "top";
        const tickIndexes = new Set([0, Math.floor(buckets.length / 2), buckets.length - 1]);
        if (!narrow) {
            tickIndexes.add(Math.floor(buckets.length / 4));
            tickIndexes.add(Math.floor(3 * buckets.length / 4));
        }
        for (const index of tickIndexes) {
            const edge = index === 0 || index === buckets.length - 1;
            const formatter = bucketSeconds > 3600
                ? (narrow ? dayLabel : dateLabel)
                : (edge && !narrow ? dateLabel : timeLabel);
            context.textAlign = index === 0 ? "left" : index === buckets.length - 1 ? "right" : "center";
            const position = index === 0 ? left : index === buckets.length - 1 ? right : x(index);
            context.fillText(formatter.format(new Date(buckets[index].start_at)), position, bottom + 8);
        }

        if (focusedBin !== null) {
            context.strokeStyle = "#777";
            context.beginPath();
            context.moveTo(x(focusedBin), top);
            context.lineTo(x(focusedBin), bottom);
            context.stroke();
        }

        const drawOrder = visibleSuites.filter(suite => suite !== selected).concat(selected);
        for (const suite of drawOrder) {
            const color = colorOf(suite);
            context.strokeStyle = color;
            context.fillStyle = color;
            context.lineWidth = suite === selected ? 2.75 : 1.6;
            const points = buckets.map(bucket => seriesY(bucket, suite));
            for (const incomplete of [false, true]) {
                context.setLineDash(incomplete ? [5, 4] : []);
                context.beginPath();
                for (let index = 1; index < points.length; index++) {
                    if (points[index - 1] === null || points[index] === null) continue;
                    const gap = !buckets[index - 1].covered || !buckets[index].covered;
                    if (gap !== incomplete) continue;
                    context.moveTo(x(index - 1), points[index - 1]);
                    context.lineTo(x(index), points[index]);
                }
                context.stroke();
            }
            context.setLineDash([]);
            for (const [index, bucket] of buckets.entries()) {
                const isolated = points[index - 1] == null && points[index + 1] == null;
                const open = !bucket.covered;
                if (points[index] === null || (!open && !isolated && index !== focusedBin)) continue;
                context.beginPath();
                context.arc(x(index), points[index], open ? 3.25 : 2.5, 0, Math.PI * 2);
                if (open) context.stroke();
                else context.fill();
            }
        }
    }

    function select(suite) {
        selected = suite;
        visibleSuites = suites.slice(0, 5);
        if (!visibleSuites.includes(suite)) visibleSuites.push(suite);
        legend.replaceChildren();
        for (const name of visibleSuites) {
            const item = document.createElement("li");
            const swatch = document.createElement("span");
            swatch.setAttribute("aria-hidden", "true");
            swatch.style.backgroundColor = colorOf(name);
            item.append(swatch, name);
            item.classList.toggle("selected", name === suite);
            legend.append(item);
        }
        hideChartTooltip(canvas);
        draw();
    }

    function pointAt(event) {
        if (!axis) return;
        const offset = event.clientX - canvas.getBoundingClientRect().left - canvas.clientLeft - axis.left;
        const index = Math.max(0, Math.min(trend.buckets.length - 1, Math.floor(offset / axis.bucketWidth)));
        inspect(index, event);
    }

    canvas.addEventListener("pointermove", event => { if (event.pointerType !== "touch") pointAt(event); });
    canvas.addEventListener("pointerup", event => { if (event.pointerType === "touch") pointAt(event); });
    canvas.addEventListener("pointerleave", event => { if (event.pointerType !== "touch") leaveChartTooltip(canvas); });
    canvas.addEventListener("blur", () => hideChartTooltip(canvas));
    canvas.addEventListener("keydown", event => {
        if (!trend || !axis || !["ArrowLeft", "ArrowRight", "Home", "End"].includes(event.key)) return;
        event.preventDefault();
        const last = trend.buckets.length - 1;
        const next = {
            Home: 0, End: last,
            ArrowLeft: Math.max(0, (focusedBin ?? last + 1) - 1),
            ArrowRight: Math.min(last, (focusedBin ?? -1) + 1),
        };
        inspect(next[event.key], undefined, true);
    });
    new ResizeObserver(draw).observe(canvas);

    return {
        select,
        render(data, names, suite) {
            trend = data;
            suites = names;
            focusedBin = null;
            const duration = data.bucket_seconds < 3600
                ? `${data.bucket_seconds / 60} min` : `${data.bucket_seconds / 3600}h`;
            sizeLabel.textContent = `${duration} per point · UTC${names.length > 5 ? " · Top 5 and selected suite" : ""}`;
            select(suite);
        },
    };
}
