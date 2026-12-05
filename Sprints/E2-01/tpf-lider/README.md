# tpf-lider

Base do nó líder para o sistema de arquivo distribuído sobre Discord (Java 17 + JDA).

## Pré-requisitos
- Java 17 ou superior
- Maven 3.8+
- Aplicação criada no [Discord Developer Portal](https://discord.com/developers/applications) com o **Message Content Intent** ativado.

## Configuração
Define as seguintes variáveis de ambiente antes de arrancar o bot (nunca faças commit destes valores):

**Windows (PowerShell):**
```powershell
$env:DISCORD_TOKEN="o_teu_token_aqui"
$env:DISCORD_GUILD_ID="id_do_servidor_discord"
```

**Linux / macOS:**
```bash
export DISCORD_TOKEN="o_teu_token_aqui"
export DISCORD_GUILD_ID="id_do_servidor_discord"
```

## Execução
Dentro da pasta `tpf-lider`, compila e arranca o bot:

```bash
mvn clean compile exec:java -Dexec.mainClass="tpf.LeaderBot"
```

## Sprint E2-02

O líder escreve em `registos.log`, guarda os eventos em `eventos-lider.txt`,
gera `master.key` na primeira execução e cria chunks em `selados/`.

Os diagramas UML do fluxo e das classes estão em:

- `E2-02-Fluxo-Leader.puml`
- `E2-02-Classes.puml`
- `Explicacao-E2-02-Registo-Duravel.pdf` — explicação do fluxo e das decisões de implementação.

### Configuração

Os parâmetros podem ser alterados no arranque:

```bash
mvn test
mvn exec:java -Dtpf.chunkMaxBytes=65536 -Dtpf.padBytes=4096 -Dtpf.selagemMs=5000
```

### Formato de `registos.log`

Cada linha usa `lsn;instante;autor;canal;texto`, onde os três últimos campos
estão em Base64. O `lsn` começa em 1 após a primeira execução e continua a
partir do último valor encontrado no ficheiro.

### Formato binário do chunk

O chunk começa com um inteiro de 32 bits com a quantidade de registos. Cada
registo contém:

1. `lsn`: inteiro longo de 64 bits;
2. `instante`: inteiro longo de 64 bits;
3. `autor`: inteiro de comprimento de 32 bits seguido dos bytes UTF-8;
4. `canal`: inteiro de comprimento de 32 bits seguido dos bytes UTF-8;
5. `texto`: inteiro de comprimento de 32 bits seguido dos bytes UTF-8.

Todos os inteiros são escritos em ordem de bytes *big-endian*. Os bytes finais
são zeros de padding até o tamanho total ser múltiplo de `PAD_BYTES`.

### Formato cifrado

Cada chunk gera um salt de 32 bytes e um nonce de 12 bytes. A DEK é obtida por
HKDF-SHA256 da `master.key`, com salt aleatório e info `tpf-chunk-v1`. O texto
com padding é cifrado por AES-256-GCM, com tag de 128 bits.

O AAD é: ASCII `tpf-v1`, seguido da `keyVersion` como inteiro de 32 bits
*big-endian*, depois do salt e do nonce.

`selados/<chunkId>.bin` contém texto cifrado e tag. `chunkId` é o SHA-256
hexadecimal desses bytes. `selados/<chunkId>.hdr` contém
`keyVersion;saltBase64;nonceBase64`.

## Sprint E2-03 — comunicação e escrita replicada

O líder abre um hub WebSocket na porta `8765` (configurável por
`-Dtpf.porto=...`). A réplica regista-se com `OLA;<id>;<chavePublicaB64>;<token>`
e as ligações seguintes usam `OLA;<id>`. O hub responde `DESAFIO;<nonceB64>`;
a réplica assina em Ed25519 o UTF-8 de `tpf-registo|<id>|<nonceB64>` e envia
`PROVA;<id>;<assinaturaB64>`. Após prova válida, `AUTENTICADA` confirma ao
cliente a conclusão do registo/autenticação. O token de uso único tem validade
de 10 minutos e só é consumido depois da prova válida.

Após autenticar, a réplica envia `SUB;tpf-r-<id>` e `SUB;tpf-ctl`. O líder
encaminha pedidos como `PUB;tpf-r-<id>;STORE;<chunkId>;<hdrB64>;<binB64>`.
O líder envia STORE apenas para bytes cifrados e cabeçalho criptográfico. A
réplica responde no tópico `tpf-lider` através de
`PUB;tpf-lider;ACK;<id>;<chunkId>;<sha256>`. Heartbeats usam
`PUB;tpf-lider;HB;<id>;<usados>;<quota>` e o inventário usa
`PUB;tpf-lider;INVENTARIO;<id>;<chunkId1>,<chunkId2>,...`.
Publicações e subscrições em tópicos não autorizados encerram a ligação.

O processo da réplica é um projeto Maven separado:

```bash
cd Sprints/E2-01/tpf-replica
mvn package
java -cp target/classes tpf.ReplicaService replica1 ws://localhost:8765 8388608 TOKEN
```

Inicia cada réplica num processo/pasta de trabalho independente, com id e token
distintos. A primeira execução guarda as chaves Ed25519 em `dados-<id>/`;
ficheiros `.bin` e `.hdr` também ficam nessa pasta e os eventos em
`eventos-<id>.txt`. A chave privada só tem permissões do dono. Os `.bin` são
validados pelo SHA-256 antes de armazenamento; ACK só é emitido após a gravação
atómica de ambos os ficheiros. A réplica não recebe a master key, registos em
claro nem o catálogo.

O catálogo do líder fica em `catalogo.txt`, com
`chunkId;lsnDe;lsnAte;tamanho;replicas;estado`. É atualizado por substituição
atómica. `DURAVEL` requer `max(W_MIN, floor(R/2)+1)` ACK válidos; ter menos de
R cópias é uma condição derivada, independente do estado de durabilidade.

Os parâmetros são configuráveis por propriedades `tpf.*`: `porto`,
`periodoHbMs`, `suspeitaMs`, `mortaMs`, `tokenValidadeMs`, `r`, `wMin`,
`ackTimeoutMs`, `maxRondas`, `margemBytes`, `alfa`, `backoffMinMs` e
`backoffMaxMs`. O `/replica-token` e `/replica-remover` exigem o papel
`admin-arquivo`; tokens são respostas efémeras. `/estado` apresenta estados,
ocupação, cópias por réplica e totais do catálogo.

### Concorrência

`LeaderStore.registar` e a selagem do `Chunk` são sincronizados para serializar
LSN e blocos. O callback de selagem inicia a escrita replicada sem partilhar a
master key. `ReplicaRegistry` sincroniza heartbeats, transições, seleção e
reservas numa única secção crítica; ACK e timeout transferem ou libertam essas
reservas. `Catalog` sincroniza alterações e persistência. `ReplicatedWriter`
protege cada transferência separadamente; o WebSocket encaminha callbacks para
o writer, e os temporizadores de timeout usam o mesmo bloqueio da transferência.
O JDA executa os comandos em threads próprias; estes consultam estruturas
sincronizadas. Na réplica, callbacks WebSocket processam STORE sincronizados e
o scheduler de heartbeat lê os contadores voláteis.

### Questões de reflexão

- **Token e Ed25519:** o token prova autorização inicial para inscrever uma
  chave; Ed25519 prova posse da chave nas ligações seguintes. Quem intercetar o
  token dentro da validade pode registar primeiro uma chave pública controlada
  pelo atacante e consumir o token, impedindo o registo pretendido. Após uso ou
  expiração, deixa de ser aceite. A entrega do token deve, portanto, usar um
  canal confiável.
- **Prefixo e id assinados:** impedem reutilizar uma assinatura noutro protocolo
  e vinculam a prova ao identificador autenticado, além de ao nonce.
- **Escolha e reserva atómicas:** sem a secção crítica, dois chunks podem ler a
  mesma capacidade livre e ambos selecionar a mesma réplica, excedendo quota.
- **W_MIN e maioria:** o mínimo evita que uma configuração de R elevado aceite
  confirmação trivial; a maioria escala com R. Com R=5 são necessários 3 ACK.
  W=1 reduz durabilidade a uma cópia; exigir R ACKs aumenta a segurança contra
  falha de nós mas reduz disponibilidade.
- **Maioria e consistência:** há um único líder e os chunks são imutáveis,
  endereçados por hash; não há escritas concorrentes para resolver nem versões
  conflitantes sobre o mesmo chunk.
- **ALFA:** aumenta ou diminui o peso relativo do espaço livre. Com α=0, o
  fator livre é 1 para todos; o espaço livre ainda atua como filtro mínimo
  `tamanho + margem`, mas não influencia a pontuação.
- **ACK após ATOMIC_MOVE:** evita declarar uma cópia durável antes de os bytes
  estarem integralmente instalados no nome definitivo.
- **ID autenticado:** o líder confia na identidade da sessão Ed25519, não num
  campo livre fornecido pelo cliente, e assim impede ACK em nome de outra réplica.

### Diagramas PlantUML do E2-03

- `E2-03-Login-Ed25519.puml` — token, registo inicial, desafio-resposta e reconexão.
- `E2-03-Escrita-Replicada.puml` — selagem, colocação, STORE, ACK e quórum.
- `E2-03-Heartbeat-Colocacao.puml` — heartbeats, estados e reservas de capacidade.
- `E2-03-Arquitetura-Classes.puml` — classes e relações entre líder e réplica.
- `E2-03-Comandos-Discord.puml` — comandos administrativos de tokens, estado e remoção.
