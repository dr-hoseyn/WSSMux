"""Run in the isolated lab only. Rotate the first implementation each pass."""
import asyncio as a
import os
import lab

async def run():
    variants = {"stock":lab.BASE, "before":"before/target/release/wssmux", "after":lab.BIN}
    order = list(variants)
    async with await a.start_server(lab.echo,lab.HOST,lab.TARGET,backlog=4096):
        for i in range(3):
            for label in order[i:]+order[:i]:
                lab.BIN = variants[label]
                server = lab.start("server",label=="stock")
                try:
                    await a.sleep(.2)
                    client = lab.start("client",label=="stock")
                    try:
                        await lab.ready(label)
                        for n in (1,100,1024,10000):
                            await a.wait_for(lab.bench(label,[server,client],n),120)
                    finally:
                        await lab.stop(client)
                finally:
                    await lab.stop(server)

a.run(run())
