import asyncio
import json
import os
import re

from websockets.asyncio.server import serve

# Salas ativas: cada sala contém as conexões dos jogadores.
salas = {}


async def enviar_para_sala(sala, mensagem, ignorar=None):
    """Envia uma mensagem para todos os jogadores da sala."""
    conexoes = list(salas.get(sala, set()))

    if not conexoes:
        return

    resultados = await asyncio.gather(
        *[
            jogador.send(mensagem)
            for jogador in conexoes
            if jogador != ignorar
        ],
        return_exceptions=True,
    )

    # Remove conexões que já não aceitam mensagens.
    for jogador, resultado in zip(
        [j for j in conexoes if j != ignorar], resultados
    ):
        if isinstance(resultado, Exception):
            salas.get(sala, set()).discard(jogador)


async def jogador_conectado(websocket):
    sala_atual = None

    try:
        async for texto in websocket:
            try:
                dados = json.loads(texto)
            except json.JSONDecodeError:
                await websocket.send(json.dumps({
                    "tipo": "erro",
                    "mensagem": "A mensagem precisa estar em formato JSON."
                }))
                continue

            if not isinstance(dados, dict):
                await websocket.send(json.dumps({
                    "tipo": "erro",
                    "mensagem": "Formato de mensagem inválido."
                }))
                continue

            acao = dados.get("acao")

            # Entrar em uma sala usando um código, por exemplo: SALA123.
            if acao == "entrar":
                codigo = str(dados.get("sala", "")).strip().upper()

                if not re.fullmatch(r"[A-Z0-9_-]{3,20}", codigo):
                    await websocket.send(json.dumps({
                        "tipo": "erro",
                        "mensagem": "Código de sala inválido. Use de 3 a 20 letras ou números."
                    }))
                    continue

                # Se já estava em outra sala, sai dela primeiro.
                if sala_atual is not None:
                    salas.get(sala_atual, set()).discard(websocket)
                    await enviar_para_sala(
                        sala_atual,
                        json.dumps({"tipo": "jogador_saiu"}),
                        ignorar=websocket,
                    )

                sala_atual = codigo
                salas.setdefault(sala_atual, set()).add(websocket)

                await websocket.send(json.dumps({
                    "tipo": "entrou",
                    "sala": sala_atual,
                    "jogadores": len(salas[sala_atual]),
                }))

                await enviar_para_sala(
                    sala_atual,
                    json.dumps({
                        "tipo": "jogador_entrou",
                        "jogadores": len(salas[sala_atual]),
                    }),
                    ignorar=websocket,
                )

            # Repassa atualizações do jogo para os outros jogadores da sala.
            elif sala_atual is not None:
                await enviar_para_sala(
                    sala_atual,
                    json.dumps(dados, ensure_ascii=False),
                    ignorar=websocket,
                )

            else:
                await websocket.send(json.dumps({
                    "tipo": "erro",
                    "mensagem": "Entre em uma sala antes de enviar dados."
                }))

    except Exception as erro:
        print("Conexão encerrada:", erro)

    finally:
        if sala_atual is not None:
            jogadores = salas.get(sala_atual)
            if jogadores is not None:
                jogadores.discard(websocket)

                if not jogadores:
                    salas.pop(sala_atual, None)
                else:
                    await enviar_para_sala(
                        sala_atual,
                        json.dumps({
                            "tipo": "jogador_saiu",
                            "jogadores": len(jogadores),
                        }),
                    )


async def main():
    porta = int(os.environ.get("PORT", "10000"))

    print(f"Servidor Corrida dos Números iniciado na porta {porta}.")

    async with serve(
        jogador_conectado,
        "0.0.0.0",
        porta,
        ping_interval=20,
        ping_timeout=20,
        max_size=65536,
    ):
        await asyncio.Future()  # Mantém o servidor ligado.


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("Servidor desligado.")
