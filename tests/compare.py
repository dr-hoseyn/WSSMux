"""Run in the isolated lab only. Rotate the first implementation each pass."""
import asyncio as a
import lab

async def run():
    variants = {"stock":lab.BASE, "one":lab.BIN, "after":lab.BIN, "stock1":lab.BASE}
    order = list(variants)
    async with await a.start_server(lab.echo,lab.HOST,lab.TARGET,backlog=4096):
        for turn in range(8):
            i=turn%len(order)
            for label in order[i:]+order[:i]:
                lab.BIN = variants[label]
                options=dict(legacy=label.startswith("stock"),workers=1 if label in ("one","stock1") else 2)
                server = lab.start("server",**options)
                try:
                    await a.sleep(.2)
                    client = lab.start("client",**options)
                    try:
                        await lab.ready(label)
                        for n in ((1,100,1024,10000) if turn<4 else (1,)):
                            await a.wait_for(lab.bench(label,[server,client],n),120)
                    finally:
                        await lab.stop(client)
                finally:
                    await lab.stop(server)

a.run(run())
