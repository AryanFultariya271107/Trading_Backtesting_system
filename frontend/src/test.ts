import './styles/style.css';
import {
    CandlestickSeries,
    ColorType,
    createChart,
    type CandlestickData,
    type ChartOptions,
    type DeepPartial,
    type UTCTimestamp,
} from 'lightweight-charts';

function toUtcTimestamp(seconds: number): UTCTimestamp {
    return Math.floor(seconds) as UTCTimestamp;
}

const container = document.getElementById('container');
if (!container) {
    throw new Error('Missing #container element');
}

const chartOptions: DeepPartial<ChartOptions> = {
    autoSize: true,
    layout: {
        textColor: 'black',
        background: { type: ColorType.Solid, color: 'white' },
    },
    grid: {
        vertLines: { color: '#D6DCDE' },
        horzLines: { color: '#D6DCDE' },
    },
};

const chart = createChart(container, chartOptions);

const series = chart.addSeries(CandlestickSeries, {
    upColor: '#26a69a',
    downColor: '#ef5350',
    wickUpColor: '#26a69a',
    wickDownColor: '#ef5350',
    borderVisible: false,
});

series.setData(generateCandles());
chart.timeScale().fitContent();

// Sample data: a seeded random walk, so the chart looks the same on every load.
function generateCandles(count = 120): CandlestickData<UTCTimestamp>[] {
    let seed = 7;
    const random = () => (seed = (seed * 16807) % 2147483647) / 2147483647;
    const day = 24 * 60 * 60;
    let time = Date.UTC(2024, 0, 1) / 1000;
    let close = 100;
    const candles: CandlestickData<UTCTimestamp>[] = [];

    for (let i = 0; i < count; i++) {
        const open = close;
        close = open + (random() - 0.5) * 6;
        const high = Math.max(open, close) + random() * 2.5;
        const low = Math.min(open, close) - random() * 2.5;
        candles.push({
            time: toUtcTimestamp(time),
            open,
            high,
            low,
            close,
        });
        time += day;
    }

    return candles;
}
