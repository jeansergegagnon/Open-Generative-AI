const { setTimeout: sleep } = require('node:timers/promises');
const { parseArgs } = require('node:util');

const { values } = parseArgs({
    options: {
        endpoint: { type: 'string', default: 'http://127.0.0.1:7866/mcp' },
        once: { type: 'boolean' },
    },
});

async function readPage(cursor) {
    const response = await fetch(values.endpoint, {
        method: 'POST',
        headers: {
            'Content-Type': 'application/json',
            Accept: 'application/json, text/event-stream',
        },
        signal: AbortSignal.timeout(10000),
        body: JSON.stringify({
            jsonrpc: '2.0',
            id: 1,
            method: 'tools/call',
            params: {
                name: 'wangp_session',
                arguments: { action: 'list_queue', arguments: cursor ? { cursor } : {} },
            },
        }),
    });
    if (!response.ok) throw new Error(`HTTP ${response.status}`);
    const { error, result } = await response.json();
    if (error || result?.isError || !result?.structuredContent) {
        throw new Error(error?.message || result?.content?.[0]?.text || 'Missing queue snapshot');
    }
    return result.structuredContent;
}

async function readQueue() {
    let page = await readPage();
    const { running_count: running, queued_count: waiting } = page;
    const tasks = [...page.tasks];
    const seenCursors = new Set();
    while (page.next_cursor) {
        const cursor = page.next_cursor;
        if (seenCursors.has(cursor)) throw new Error('WanGP repeated a queue cursor');
        seenCursors.add(cursor);
        page = await readPage(cursor);
        tasks.push(...page.tasks);
    }
    return { running, waiting, tasks };
}

async function main() {
    do {
        try {
            const { running, waiting, tasks } = await readQueue();
            if (!values.once && process.stdout.isTTY) console.clear();
            console.log(`WanGP queue | ${new Date().toLocaleTimeString()} | Running ${running} | Waiting ${waiting}`);
            if (!values.once) console.log('Press Ctrl+C to stop.');
            if (tasks.length === 0) console.log('Queue is empty.');
            else console.table(tasks.map(task => ({
                Position: task.position,
                Status: task.status,
                Model: task.model_type,
                Prompt: task.prompt.replace(/\p{Cc}+/gu, ' ').slice(0, 80),
            })));
        } catch (error) {
            if (values.once) throw error;
            if (process.stdout.isTTY) console.clear();
            console.error(`WanGP queue unavailable. ${error.message}`);
        }
        if (!values.once) await sleep(3000);
    } while (!values.once);
}

main().catch(error => {
    console.error(error.message);
    process.exitCode = 1;
});
