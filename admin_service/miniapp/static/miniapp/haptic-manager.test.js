const test = require('node:test');
const assert = require('node:assert/strict');
const { createHapticManager } = require('./haptic-manager.js');
test('preference survives restart and disabled haptics do nothing', () => {
 const values = new Map(); const storage = {getItem:k=>values.get(k), setItem:(k,v)=>values.set(k,v)};
 const calls=[]; const options={storage,navigator:{vibrate:p=>{calls.push(p);return true;}}};
 const manager=createHapticManager(options);
 assert.equal(manager.trigger('success'),true);
 manager.setHapticsEnabled(false);
 assert.equal(manager.trigger('error'),false);
 assert.equal(createHapticManager(options).getSettings().hapticsEnabled,false);
 assert.equal(calls.length,1);
 assert.deepEqual([...values.keys()],['vydno.haptics.enabled']);
});
test('deduplicates events, throttles taps and ignores hidden documents', () => {
 let now=1000; const calls=[]; const document={hidden:false};
 const m=createHapticManager({document,now:()=>now,navigator:{vibrate:p=>{calls.push(p);return true;}}});
 assert.equal(m.trigger('success',{eventKey:'confirmed:1'}),true); now+=200;
 assert.equal(m.trigger('success',{eventKey:'confirmed:1'}),false);
 assert.equal(m.trigger('selection'),true); assert.equal(m.trigger('selection'),false);
 document.hidden=true; assert.equal(m.trigger('error'),false); assert.equal(calls.length,2);
});
test('uses Telegram haptics first and tolerates absent or throwing platform/storage', () => {
 const calls=[];const m=createHapticManager({telegramHaptics:{selectionChanged:()=>calls.push('selection'),notificationOccurred:v=>calls.push(v),impactOccurred:v=>calls.push(v)}});
 m.trigger('selection');m.trigger('success');m.trigger('light');assert.deepEqual(calls,['selection','success','light']);
 assert.equal(createHapticManager().trigger('error'),false);
 const broken={getItem(){throw Error('private')},setItem(){throw Error('private')}};
 const n=createHapticManager({storage:broken,navigator:{vibrate(){throw Error('unsupported')}}});
 assert.equal(n.trigger('error'),false);assert.doesNotThrow(()=>n.setHapticsEnabled(false));
});
test('binds optional preference, enabled buttons and claimed achievement events', () => {
 const handlers={};const changes={};const control={checked:false,addEventListener:(n,f)=>changes[n]=f};const document={getElementById:()=>control,addEventListener:(n,f)=>handlers[n]=f};
 const calls=[];createHapticManager({document,navigator:{vibrate:p=>{calls.push(p);return true;}}});
 assert.equal(control.checked,true);
 handlers.pointerdown({target:{closest:()=>({disabled:true})}});assert.equal(calls.length,0);
 handlers.pointerdown({target:{closest:()=>({disabled:false})}});assert.equal(calls.length,1);
 handlers['vydno:achievement-celebration']({detail:{notificationId:5}});assert.equal(calls.length,2);
 handlers['vydno:achievement-celebration']({detail:{notificationId:5}});assert.equal(calls.length,2);
 control.checked=false;changes.change(); assert.equal(control.checked,false);
});
