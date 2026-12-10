# Diretivas do Projeto — Infra SLA Observability

## 1. Gravação Automática via MCP
- Sempre que criares ou atualizares qualquer ficheiro (`checkpoint.md`, `.py`, `.sql`, `.md`):
  1. Utiliza a ferramenta MCP `write_file` para gravar diretamente no disco local.
  2. NUNCA disponibilizes o conteúdo apenas como artefacto solto no chat.
  3. Responde no chat apenas confirmando a gravação em 1 a 2 linhas.

## 2. Memória e Estado do Projeto
- Lê sempre o ficheiro `./checkpoint.md` na raiz para saber o estado atual das tarefas.
- Ao concluir qualquer entrega (como a auditoria ou novos commits), atualiza o `./checkpoint.md` no disco.

## 3. Comunicação
- Respostas ultra-concisas no chat (no máximo 3 linhas de texto).