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

## Sprint E2-04 — manutenção e recuperação

### Protocolo e parâmetros

O líder e as réplicas acrescentam `FETCH`, `DATA`, `DELETE`, `MANIFESTO`,
`MANIFESTO?`, `INVENTARIO?`, `INVENTARIO`, `POSSE?` e `POSSE`. Pedidos incluem
um UUID para associar respostas e descartar respostas tardias. O hub associa
respostas à identidade autenticada da ligação antes de as entregar ao protocolo.
Os dados de chunks e manifestos permanecem cifrados nas réplicas.

Os parâmetros E2-04 aceitam `-Dtpf.reconciliacao`,
`-Dtpf.manifesto`, `-Dtpf.esperaManifesto` e `-Dtpf.reparacoes`;
os desafios usam `DESAFIOS_POR_CHUNK=8` e `DESAFIO_BYTES=1024`.
`MANIFESTO_MS` usa 30000 ms: limita a publicação periódica a duas por minuto
quando o catálogo não muda, sem atrasar publicações causadas por alterações.
O manifesto é o catálogo em UTF-8 no formato de linhas já usado em
`catalogo.txt` (`chunkId;lsnDe;lsnAte;tamanho;replicas;estado`), cifrado por
`ChunkCrypto`; o hash identifica os bytes cifrados. A versão crescente fica em
`manifesto.version`. Os desafios são persistidos em `desafios.txt` como
`chunkId;inicio;comprimento;nonceBase64;sha256(nonce||bytes)` e os já usados
em `desafios-usados.txt`.

### Manutenção e recuperação

O `Reconciler` executa reparação, remoção de excesso, um desafio de posse e
publicação do manifesto por ronda. Conta cópias em réplicas `VIVA` ou
`SUSPEITA`; para reparar, usa primeiro `selados/` e, na sua ausência, pede um
`FETCH` e valida o hash antes de reenviar. O inventário incorpora cópias
conhecidas e apaga da réplica chunks desconhecidos. `DELETE` e a atualização do
catálogo são refletidos no evento `REMOVIDO`.

`/recuperar <de> <ate>` pede os chunks apenas às réplicas, ordenadas pelo
heartbeat mais recente. Cada resposta é validada pelo SHA-256 antes de
`ChunkCrypto.open` validar a tag GCM; uma falha tenta a cópia seguinte e gera
`INTEGRIDADE`, incluindo falhas de autenticação GCM (por exemplo, cabeçalho
alterado ou chave errada). Na recuperação total, o líder recolhe manifestos durante
`ESPERA_MANIFESTO_MS`, ignora hashes/tags inválidos e escolhe a versão mais
alta válida. Aplica inventários, recupera os chunks, e substitui
`registos.log` e `catalogo.txt` atomicamente. Após o último LSN recuperado, a
numeração prossegue no seguinte. Se um chunk do manifesto não existir em
nenhuma réplica ou não autenticar, os seus LSN são registados como perda, a
entrada irrecuperável é retirada do catálogo e os restantes registos são
persistidos; a recuperação total não aborta por causa dessa lacuna.

A janela nominal de perda é `SELAGEM_MS + ACK_TIMEOUT_MS`: com os valores
base de 5000 ms e 4000 ms, cerca de 9 s. Inclui os registos ainda no chunk
aberto ou selados sem quórum durável; não é uma promessa de limite para
indisponibilidade prolongada ou várias rondas de timeout.

### Concorrência

| Estado partilhado | Sincronização |
|---|---|
| Catálogo em memória e respetiva persistência | Métodos `synchronized` de `Catalog`; cada alteração escreve um temporário e faz `ATOMIC_MOVE`. Um ACK termina `Catalog.confirmar` antes de o reconciliador obter um snapshot por `entradas()`. |
| Réplicas, heartbeats, reservas e ocupação | Métodos `synchronized` de `ReplicaRegistry`; alterações de ACK, heartbeat e reserva são serializadas. |
| Transferências e respostas | `ReplicatedWriter` protege transferências; `ReplicaProtocol` correlaciona respostas com mapas concorrentes e futures por pedido. |
| Agendamento de manutenção | Um `ScheduledExecutorService` de uma thread executa as rondas do `Reconciler`; acesso ao catálogo continua sincronizado com callbacks do hub. |
| Registos e LSN | `LeaderStore` sincroniza registo e selagem. A recuperação total só corre no arranque, antes de aceitar comandos de registo. |

O reconciliador não lê diretamente o mapa interno: `Catalog.entradas()` devolve
uma cópia imutável enquanto detém o mesmo monitor que o ACK usa para atualizar
e persistir a entrada. Assim, não observa a entrada a meio da atualização.

### Questões de reflexão

- **Porque o catálogo é necessário:** chunks isolados são bytes cifrados sem
  mapeamento para intervalos LSN nem lista de cópias. O catálogo fornece essa
  estrutura, indispensável para localizar e ordenar os dados; o manifesto
  conserva-a cifrada para recuperação total.
- **Manifesto antigo e autenticidade:** ao regressar com v1, a réplica continua
  a anunciar chunks do inventário, mas o líder escolhe o manifesto autenticado
  de versão superior. Um manifesto falso falha o hash ou a tag AES-GCM; a
  réplica não possui a master key para o criar.
- **Zero-knowledge:** o manifesto expõe à réplica apenas bytes cifrados, sem
  conteúdo dos registos, chave mestra ou catálogo legível.
- **Hash do texto cifrado:** o identificador verifica os bytes armazenados sem
  expor igualdade/conteúdo em claro; calcular sobre texto claro permitiria
  correlação e não verificaria a representação efetivamente replicada.
- **Verificação:** `ChunkCrypto` constrói o AAD e autentica GCM;
  `Recovery.decode` compara o SHA-256 com `chunkId` antes de abrir o chunk.
  `Recovery.recuperarTudo` valida hash/tag de cada manifesto e mantém a versão
  válida mais alta.
- **Concorrência do ACK:** uma leitura durante a atualização poderia combinar
  o estado antigo com a nova lista de réplicas e decidir uma reparação indevida.
  O monitor de `Catalog` cobre tanto a mutação como a persistência e o snapshot.
- **Réplicas suspeitas:** contam para evitar reparações duplicadas durante uma
  pausa/rede instável; a Falha 4 (contar apenas `VIVA`) deve demonstrar o custo
  de ignorar cópias que continuam presentes.
- **Falha do líder:** a perda esperada é o chunk aberto e chunks sem quórum
  `DURAVEL`, dentro da janela nominal de cerca de 9 s com os valores base.
- **Desafios de posse:** são gerados pelo líder com nonce aleatório e nunca
  reutilizados; a réplica responde por hash dos bytes e não pode prever o
  desafio nem forjar bytes diferentes.
- **Vários líderes:** candidatos com a mesma master key introduziriam
  concorrência em versões de manifesto, colocação e LSN. Seria necessário um
  protocolo de eleição/consenso e fencing, fora do âmbito deste trabalho.

### Experiências e secção 13

#### Falhas injetadas

As falhas são ativadas individualmente com `-Dtpf.falhaN=true`. As falhas 1,
2, 4, 5 e 6 são ativadas no processo líder; a Falha 3 é ativada no processo da
réplica que se pretende terminar. São apenas instrumentação de ensaio e não
devem ser usadas numa execução normal.

| Propriedade | Efeito injetado |
|---|---|
| `tpf.falha1` | Desativa a contabilização de reservas de espaço antes do ACK, permitindo sobrecolocação concorrente. |
| `tpf.falha2` | Calcula o `chunkId` do chunk selado sobre o texto em claro, em vez do texto cifrado. |
| `tpf.falha3` | A réplica envia ACK depois da validação e antes de gravar; terminar o processo imediatamente após `FALHA3_ACK_ANTES_GRAVACAO` torna a falha reproduzível. |
| `tpf.falha4` | O reconciliador conta apenas réplicas `VIVA`, ignorando cópias em `SUSPEITA`. |
| `tpf.falha5` | A recuperação total pára no primeiro manifesto válido recebido, em vez de aguardar e comparar as versões. |
| `tpf.falha6` | Usa nonce GCM de 12 bytes a zero para todos os chunks. |

As experiências de aceitação ainda exigem quatro réplicas em processos
independentes, os comandos Discord e interrupções controladas (`kill -9`,
`kill -STOP`/`kill -CONT`). Não foram executadas nesta implementação; os
resultados abaixo ficam explicitamente pendentes e não devem ser interpretados
como medições.

| Ensaio | Métricas/resultados |
|---|---|
| 11(a) | Pendente: recuperação 1–90, manifesto antigo, remoção de excesso e perda esperada de 91–95. |
| 11(b) | Pendente: ocupação e desvio-padrão para α = 0, 1 e 2. |
| 11(c) | Pendente: início/duração da reparação, chunks reparados e excesso após regresso. |
| 11(d) | Pendente: convergência para R = 2, 4, 3 e colocação na réplica E. |
| 11(e), 11(e) variante | Pendente: registos perdidos, janela de durabilidade e seleção do manifesto mais alto. |
| 11(f) | Pendente: deteção de corrupção/remoção e perda após recuperação. |

| Falha injetada | Escritas aceites, mínimo de cópias, perdas, deteção e reposição |
|---|---|
| 1 — reserva desativada | Pendente de execução e ArquivoCheck. |
| 2 — hash em claro | Pendente de execução e ArquivoCheck. |
| 3 — ACK antes de gravar | Pendente de execução e ArquivoCheck. |
| 4 — ignorar SUSPEITA | Pendente de execução e ArquivoCheck. |
| 5 — primeiro manifesto | Pendente de execução e ArquivoCheck. |
| 6 — nonce fixo | Pendente de execução e ArquivoCheck. |

O executável independente `Sprints/E2-01/arquivo-check` analisa pastas do
líder/réplicas e `falhas.txt`; a sua execução não substitui os ensaios de
integração nem o preenchimento destas medições.
