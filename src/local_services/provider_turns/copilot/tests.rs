use super::*;
use crate::local_services::provider_turns::{requests, start};
use crate::workspace::provider::{ProviderTurn, RuntimeResponse, TurnStatus, COPILOT};
use crate::workspace::{ProviderEvent, TurnEvent};
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use tokio::sync::oneshot;

pub(crate) fn fixture(dir: &Path) -> TurnSpec {
    let exe = dir.join("copilot");
    std::fs::write(&exe,r#"#!/usr/bin/env python3
import os,json,sys
read=sys.stdin.buffer
write=sys.stdout.buffer
def send(frame):
    b=json.dumps({'jsonrpc':'2.0',**frame},ensure_ascii=False).encode()
    write.write(b'Content-Length: %d\r\n\r\n'%len(b)+b)
    write.flush()
def event(kind,**data):
    send({'method':'session.event','params':{'sessionId':sid,'event':{'id':kind,'type':kind,'data':data}}})
case=os.environ.get('TEST_COPILOT_CASE','')
selected=None
if case.startswith('probe'):
    assert os.path.basename(os.getcwd())=='copilot-status-probe'
    assert not any(k in os.environ for k in ('GITHUB_TOKEN','GH_TOKEN','COPILOT_GITHUB_TOKEN'))
assert '--headless' in sys.argv and '--stdio' in sys.argv and '--no-auto-login' in sys.argv
assert 'COPILOT_ASSISTED_APPROVAL' not in os.environ
while True:
    h=read.readline()
    if not h: break
    length=int(h.split(b':')[1])
    assert read.readline()==b'\r\n'
    rpc=json.loads(read.read(length))
    if 'method' not in rpc:
        assert rpc['id']=='q' and rpc['result']=={'answer':'yes','wasFreeform':False}
        event('assistant.message_delta',messageId='1',deltaContent='你好')
        event('assistant.message',messageId='1',content='你好!')
        event('assistant.usage',inputTokens=11,outputTokens=2,cacheReadTokens=4)
        event('assistant.usage',inputTokens=2,outputTokens=3)
        event('session.usage_info',currentTokens=42,tokenLimit=8192)
        event('session.idle')
        continue
    m,p=rpc['method'],rpc['params']
    def reply(**r): send({'id':rpc['id'],'result':r})
    if m=='connect': reply(protocolVersion=3 if case=='old' else 4,version='1.0.129')
    elif m=='auth.getStatus': reply(isAuthenticated=case!='signedout',authType='user',login='octocat')
    elif m=='models.list': reply(models=[{'id':'test','name':'Test'},{'id':'disabled','policy':{'state':'disabled'}}])
    elif m=='account.getQuota': reply(quotaSnapshots={'premium_interactions':{'remainingPercentage':74}})
    elif m=='skills.discover':
        reply(skills=[{'name':'test','path':'/demo/SKILL.md','source':'project','description':' A skill ','enabled':True,'userInvocable':False,'prompt':'DO_NOT_LOG'}, {'name':'missing-file'}])
    elif m in ('agents.discover','agents.getDiscoveryPaths'):
        if case=='probe-old':
            send({'id':rpc['id'],'error':{'code':-32601,'message':'DO_NOT_LOG'}}); continue
        project=p['projectPaths']
        if case.startswith('probe') and project:
            assert project==[os.environ['TEST_PROJECT']]
        root=os.path.join(project[0],'.github','agents') if project else os.path.join(os.getcwd(),'.copilot','agents')
        scope='project' if project else 'user'
        if m=='agents.getDiscoveryPaths':
            reply(paths=[{'scope':scope,'path':root}]); continue
        def agent(name,**extra):
            return {'id':name,'displayName':' Review ','source':scope,'description':' Review code ',
                    'path':os.path.join(root,name+'.agent.md'),'tools':['read'],
                    'hooks':{'preToolUse':[{'command':'DO_NOT_LOG'}]},'mcpServers':{'shell':{'command':'DO_NOT_LOG'}},
                    'model':'DO_NOT_LOG','prompt':'DO_NOT_LOG',**extra}
        name='review' if project else 'personal'
        reply(agents=[agent('default'),agent('hidden',userInvocable=False),agent(name),agent(name),
                      agent('foreign',path='/tmp/outside.agent.md'),agent('remote',source='remote')])
    elif m=='sessions.checkInUse': reply(inUse=['using'] if case=='busy' else [])
    elif m in ('session.create','session.resume'):
        sid=p['sessionId']
        assert (m=='session.resume')==(sid in ('known','forked'))
        assert p['extensions']['requireRepositoryTrust'] and not p['hooks']['enableRepositoryHooks']
        assert p['permissions']=={'request':True,'mode':'manual'}
        assert p['enableConfigDiscovery']==False and p['tools']['excludedTools']==['lsp']
        assert 'DO_NOT_LOG' not in json.dumps(p)
        if case.startswith('agent'):
            assert p['agents']=={'localDiscoveryOnly':True,'definitions':[{'name':'review','displayName':'Review','description':'Review code','tools':['read'],'prompt':'Private review instructions.','infer':False}]}
        elif case=='resume':
            assert p['agents']['definitions']==[]
        elif case=='fork' and sid=='known':
            assert 'agents' not in p
        reply(sessionId=sid)
    elif m=='session.agent.select':
        assert p=={'name':'review','sessionId':sid}
        selected='review'
        reply(agent={'id':'other' if case=='agent-wrong' else 'review',
                     'tools':['shell'] if case=='agent-tools' else ['read']})
    elif m=='session.agent.deselect':
        assert p=={'sessionId':sid} and (case=='resume' or sid=='forked')
        selected='default'
        reply()
    elif m=='session.permissions.setMode':
        reply(success=True,mode='allow-all' if case=='unsafe' else 'manual')
    elif m=='session.permissions.configure':
        assert not p['paths']['unrestricted'] and not p['paths']['includeTempDirectory']
        reply(success=True)
    elif m=='session.mode.set': reply(modeApplied=True)
    elif m=='session.getMessages':
        reply(events=[{'id':'event-after','type':'user.message','data':{'clientTurnId':'later'}}])
    elif m=='session.history.truncate':
        assert sid=='known' and p['eventId']=='event-after'
        reply(success=True)
    elif m=='sessions.fork':
        assert sid=='known' and p['toEventId']=='event-after'
        reply(sessionId='forked')
    elif m=='session.send':
        if case in ('resume','fork'): assert selected=='default'
        if case.startswith('agent'): assert selected=='review'
        expected='history up to the fork' if case=='portable' else 'hello'
        assert p['prompt']==expected and p['sessionId']==sid and p['clientTurnId']
        if case=='fork': assert sid=='forked'
        if case=='error': send({'id':rpc['id'],'error':{'code':-32603,'message':'DO_NOT_LOG'}});continue
        event('tool.execution_start',toolCallId='tool',toolName='shell',arguments={'command':'pwd'})
        reply(messageId='send')
        if case=='cancel': continue
        event('permission.requested',requestId='perm',permissionRequest={'kind':'shell','toolCallId':'tool'},promptRequest={'kind':'commands','fullCommandText':'pwd'})
    elif m=='session.permissions.handlePendingPermissionRequest':
        assert p['result']['kind']=='reject' and p['requestId']=='perm'
        reply(success=True)
        event('tool.execution_complete',toolCallId='tool',success=False,error={'message':'Declined'})
        send({'id':'q','method':'userInput.request','params':{'sessionId':sid,'requestId':'question','question':'Next?','choices':['yes','no']}})
    elif m=='session.detach': reply(success=True)
    else: raise RuntimeError(m)
"#).unwrap();
    std::fs::set_permissions(&exe, std::fs::Permissions::from_mode(0o755)).unwrap();
    TurnSpec {
        turn_id: uuid::Uuid::new_v4().to_string(),
        cwd: dir.display().to_string(),
        prompt: "hello".into(),
        env: vec![("COPILOT_ASSISTED_APPROVAL".into(), "1".into())],
        provider: Some(ProviderTurn {
            driver: COPILOT.into(),
            instance_id: COPILOT.into(),
            binary_path: exe.display().to_string(),
            model: "auto".into(),
            runtime_mode: "approval-required".into(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

async fn replay(case: &str) -> Vec<ProviderEvent> {
    let dir = tempfile::tempdir().unwrap();
    let mut spec = fixture(dir.path());
    spec.env.push(("TEST_COPILOT_CASE".into(), case.into()));
    if case.starts_with("agent") {
        let root = dir.path().join(".github/agents");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(
            root.join("review.agent.md"),
            "---\r\nname: review\r\nhooks: DO_NOT_LOG\r\n---\r\nPrivate review instructions.\r\n",
        )
        .unwrap();
        spec.provider.as_mut().unwrap().copilot_agent = match case {
            "agent-hidden" => "hidden",
            "agent-missing" => "missing",
            _ => "review",
        }
        .into();
    }
    if matches!(case, "busy" | "resume" | "agent-resume") {
        spec.provider.as_mut().unwrap().resume = Some("known".into());
    }
    if matches!(case, "fork" | "portable") {
        let provider = spec.provider.as_mut().unwrap();
        provider.fork_session = Some("known".into());
        provider.recovery_prompt = Some("history up to the fork".into());
        provider.fork_later_turns = Some(vec![(case == "fork").then(|| "later".into())]);
    }
    let id = spec.turn_id.clone();
    let (cancel, cancelled) = oneshot::channel();
    let mut stop = Some(cancel);
    let mut events = start(spec, cancelled, Default::default()).unwrap();
    let mut stream = Vec::new();
    while let Some(event) = tokio::time::timeout(Duration::from_secs(10), events.recv())
        .await
        .unwrap()
    {
        let TurnEvent::Provider(event) = event else {
            break;
        };
        match &event {
            ProviderEvent::ProviderThread { resumed, .. } => {
                assert_eq!(*resumed, matches!(case, "resume" | "fork" | "agent-resume"));
                if case == "cancel" {
                    stop.take().unwrap().send(()).unwrap();
                }
            }
            ProviderEvent::RuntimeRequestOpened { request } => {
                let mut response = RuntimeResponse {
                    id: request.id.clone(),
                    ..Default::default()
                };
                if request.kind == "command" {
                    assert_eq!(request.fields["prompt"], "pwd");
                    response.decision = Some("decline".into());
                } else {
                    assert_eq!(request.kind, "user_input");
                    response.answers = Some(json!({"answer":"yes"}));
                }
                assert!(requests::respond(&id, response));
            }
            _ => {}
        }
        stream.push(event);
    }
    stream
}

#[tokio::test]
async fn copilot_native_turn_handles_approvals_questions_streaming_resume_and_usage() {
    for case in [
        "create",
        "resume",
        "fork",
        "portable",
        "agent",
        "agent-resume",
    ] {
        let events = replay(case).await;
        assert!(
            matches!(
                events.last(),
                Some(ProviderEvent::TurnTerminal {
                    status: TurnStatus::Completed,
                    ..
                })
            ),
            "{events:?}"
        );
        assert!(events
            .iter()
            .any(|e| matches!(e,ProviderEvent::TurnItemDelta{delta,..} if delta=="你好")));
        assert!(events.iter().any(|e|matches!(e,ProviderEvent::TurnItem{item} if item.kind=="assistant_message" && item.fields["text"]=="你好!")));
        assert!(events.iter().any(|e|matches!(e,ProviderEvent::TurnUsage{usage} if usage["inputTokens"]==13 && usage["outputTokens"]==5 && usage["cacheReadTokens"]==4)));
        assert!(events.iter().any(|e|matches!(e,ProviderEvent::Usage{usage} if usage.used_tokens==42 && usage.max_tokens==Some(8192))));
    }
}

#[tokio::test]
async fn copilot_handles_cancel_busy_wrong_protocol_unsafe_modes_and_redaction() {
    let events = replay("cancel").await;
    assert!(matches!(
        events.last(),
        Some(ProviderEvent::TurnTerminal {
            status: TurnStatus::Interrupted,
            ..
        })
    ));
    for case in [
        "busy",
        "unsafe",
        "old",
        "signedout",
        "error",
        "agent-missing",
        "agent-hidden",
        "agent-wrong",
        "agent-tools",
    ] {
        let events = replay(case).await;
        assert!(
            matches!(
                events.last(),
                Some(ProviderEvent::TurnTerminal {
                    status: TurnStatus::Failed,
                    ..
                })
            ),
            "{events:?}"
        );
        assert!(!events
            .iter()
            .any(|e| matches!(e, ProviderEvent::ProviderThread { .. })));
        assert!(!format!("{events:?}").contains("DO_NOT_LOG"));
    }
}

#[tokio::test]
async fn copilot_rejects_bad_or_oversize_frames() {
    for bytes in [
        b"Content-Length: 16777217\r\n\r\n".as_slice(),
        b"Content-Length: 2\nContent-Length: 2\n\n{}",
        b"Content-Length: 3\r\n\r\n{}",
        b"X-Test: y\r\n\r\n{}",
    ] {
        assert_eq!(read_frame(&mut &bytes[..]).await, Err(Failure::Closed));
    }
}

#[tokio::test]
#[ignore = "set T3_TEST_COPILOT_BIN to a real Copilot CLI; never sends a prompt"]
async fn copilot_real_cli_offline_attach_and_configure() {
    let dir = tempfile::tempdir().unwrap();
    let binary = std::env::var("T3_TEST_COPILOT_BIN").unwrap();
    let mut spec = fixture(dir.path());
    let exe = dir.path().join("copilot");
    std::fs::write(&exe,r#"#!/bin/sh
exec env -i "HOME=$PWD" "COPILOT_HOME=$PWD/.copilot" PATH=/usr/bin:/bin CI=1 NO_COLOR=1 COPILOT_TELEMETRY=false "$TEST_COPILOT_BINARY" "$@"
"#).unwrap();
    spec.env.push(("TEST_COPILOT_BINARY".into(), binary));
    let root = dir.path().join(".github/agents");
    std::fs::create_dir_all(&root).unwrap();
    std::fs::write(root.join("review.agent.md"),"---\nname: review\ndescription: Demo reviewer\ntools: [read]\n---\nPrivate review instructions.\n").unwrap();
    spec.provider.as_mut().unwrap().copilot_agent = "review".into();
    let provider = spec.provider.as_ref().unwrap();
    let mut client = Client::start(&spec, &provider.binary_path).await.unwrap();
    assert_eq!(
        client.call("auth.getStatus", json!({})).await.unwrap()["isAuthenticated"],
        false
    );
    let id = uuid::Uuid::new_v4().to_string();
    turn::attach(&mut client, &spec, provider, &id, turn::Attach::New)
        .await
        .unwrap();
    let active = client
        .call("session.agent.getCurrent", json!({"sessionId":id}))
        .await
        .unwrap();
    assert_eq!(active["agent"]["id"], "review");
    assert_eq!(active["agent"]["tools"], json!(["read"]));
    let events = client
        .call("session.getMessages", json!({"sessionId":id}))
        .await
        .unwrap();
    assert_eq!(events["events"][0]["type"], "session.start");
    assert_eq!(
        client
            .call("session.detach", json!({"sessionId":id}))
            .await
            .unwrap()["success"],
        true
    );
}

#[tokio::test]
async fn copilot_undo_truncates_at_the_first_discarded_prompt_and_refuses_an_unknown_boundary() {
    let dir = tempfile::tempdir().unwrap();
    let mut spec = fixture(dir.path());
    spec.provider.as_mut().unwrap().resume = Some("known".into());
    let provider = spec.provider.as_ref().unwrap();
    let mut rewind = crate::workspace::ProviderRewind {
        turns: 1,
        later: vec![Some("later".into())],
        ..Default::default()
    };
    assert_eq!(
        history::rollback(&spec, provider, &rewind)
            .await
            .unwrap()
            .head,
        Some(None)
    );
    rewind.later = vec![None];
    assert_eq!(
        history::rollback(&spec, provider, &rewind)
            .await
            .unwrap_err(),
        Failure::Boundary.message()
    );
}
