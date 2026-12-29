# 카프카 학습 정리

## 1. 핵심 용어

| 용어 | 뜻 | 이 프로젝트에서 |
|---|---|---|
| 브로커 | 레코드를 저장하고 전달하는 서버 | Redpanda (카프카 호환, `localhost:19092`) |
| 토픽 | 레코드가 저장되는 곳 | `MemberJoinedEvent` |
| 레코드 | 토픽에 들어가는 메시지 1건 | `{"member":{"id":1}}` |
| 파티션 | 토픽을 나눈 단위 | 현재 1개 |
| 오프셋 | 파티션 안에서 레코드의 순번 (0부터) | 0, 1, 2, ... |
| 프로듀서 | 레코드를 넣는 쪽 | `EventPublisher` |
| 컨슈머 | 레코드를 읽는 쪽 | `PostEventListener` |
| 컨슈머 그룹 | 레코드를 나눠 처리하는 컨슈머 묶음 | `PostEventListener__handle__1` 등 |

레코드는 읽어도 사라지지 않고 보관 기간 동안 남는다. 어디까지 읽었는지는 그룹별 오프셋으로 관리한다.

## 2. 이벤트가 전달되는 흐름

```
MemberDataInit (앱 시작 시 실행)
  → EventPublisher.publish(event)
  → kafkaTemplate.send("MemberJoinedEvent", event)   // 객체 → JSON
  → Redpanda의 MemberJoinedEvent 토픽
  → PostEventListener의 @KafkaListener 메서드         // JSON → 객체
```

- 토픽 이름은 `HasEventName.getEventName()`이 돌려주는 **클래스 이름**이다.
- 스프링은 레코드의 `__TypeId__` 헤더를 보고 어떤 클래스로 변환할지 정한다.
- `spring.json.trusted.packages`에 포함된 패키지의 클래스만 변환을 허용한다.

## 3. 컨슈머 그룹

> **토픽과 그룹 아이디가 모두 같은 리스너끼리는 이벤트 하나를 중복해서 처리하지 않는다.**

| 메서드 | groupId | 이벤트 1건 발생 시 |
|---|---|---|
| `handle` | `PostEventListener__handle__1` | 실행됨 |
| `handle2` | `PostEventListener__handle__2` | 둘 중 하나만 실행됨 |
| `handle2Again` | `PostEventListener__handle__2` | 둘 중 하나만 실행됨 |

- **그룹이 다르면** 각 그룹이 같은 이벤트를 따로 받는다.
- **그룹이 같으면** 파티션을 나눠 맡는다. 파티션 하나는 그룹 안에서 컨슈머 하나만 맡는다.
- 지금은 파티션이 1개라서 `handle2`와 `handle2Again` 중 하나는 쉬고 있다. 번갈아 받는 것이 아니라 맡은 쪽이 계속 받는다.
- 파티션을 늘리면 둘 다 일할 수 있지만, 이벤트 하나는 여전히 한쪽만 받는다.

이벤트 1건에 콘솔 출력은 3줄이 아니라 2줄이다.

```
handle, MemberJoinedEvent, member: 2
handle2, MemberJoinedEvent, member: 2     ← 또는 handle2-again
```

## 4. auto-offset-reset

그룹에 **저장된 오프셋이 없을 때** 어디부터 읽을지 정한다. 저장된 오프셋이 있으면 그 다음부터 이어서 읽는다.

| 값 | 의미 | 설정 위치 |
|---|---|---|
| `earliest` | 남아 있는 레코드를 처음부터 읽음 | `application.yml` |
| `latest` | 이후 새로 들어오는 레코드만 읽음 | `application-dev.yml`, `application-prod.yml` |

프로필 설정이 공통 설정을 덮어쓰므로 `dev`에서는 `latest`, `test`에서는 `earliest`가 적용된다.

## 5. 테스트 환경과 개발 환경

| | `KafkaTest` | 앱 실행 (`dev`) |
|---|---|---|
| 브로커 | `@EmbeddedKafka` (테스트용 내장) | 도커의 Redpanda |
| 도커 필요 | 아니오 | 예 |
| Redpanda에 레코드가 남는지 | 아니오 | 예 |

## 6. 자주 쓰는 명령어 (PowerShell)

```powershell
# Redpanda 실행
docker compose up -d

# 토픽 목록 / 생성 / 삭제 (삭제하면 레코드도 모두 지워짐)
docker compose exec redpanda rpk topic list
docker compose exec redpanda rpk topic create MemberJoinedEvent
docker compose exec redpanda rpk topic delete MemberJoinedEvent

# 레코드 읽기 (계속 기다림, Ctrl + C로 종료)
docker compose exec redpanda rpk topic consume MemberJoinedEvent

# 레코드 넣기 (스프링 리스너가 읽을 수 있도록 타입 헤더 포함)
'{"member":{"id":2}}' | docker compose exec -T redpanda rpk topic produce MemberJoinedEvent -H "__TypeId__:com.back.shared.member.event.MemberJoinedEvent"

# 컨슈머 그룹 상태
docker compose exec redpanda rpk group describe PostEventListener__handle__2

# 앱 실행 / 테스트
.\gradlew.bat bootRun
.\gradlew.bat test
```

- `create`는 토픽 만들기, `produce`는 레코드 넣기, `consume`은 레코드 읽기다.
- Redpanda Console: http://localhost:8090

## 7. 겪은 문제

### `UNKNOWN_TOPIC_OR_PARTITION`

- **상황:** `rpk topic consume MemberJoinedEvent` 실행 시 발생
- **원인:** 토픽이 아직 없었다. 당시에는 이벤트를 발행하는 코드가 없었고, 테스트는 내장 카프카를 써서 Redpanda에 토픽이 생기지 않았다.
- **해결:** `rpk topic create`로 만들거나 앱에서 이벤트를 발행한다. 토픽 자동 생성이 켜져 있어 첫 발행 때 토픽도 만들어진다.

### `TOPIC_ALREADY_EXISTS`

- **원인:** 이미 있는 토픽을 다시 만들려고 했다.
- **해결:** 그대로 쓰면 된다. `create`는 토픽마다 한 번만 하면 된다.

### 주의: JSON이 아닌 레코드

`hello`처럼 JSON이 아닌 값이나 타입 헤더가 없는 레코드를 넣으면 스프링 리스너에서 역직렬화 에러가 날 수 있다.
