var eC=Object.defineProperty,tC=Object.defineProperties;var nC=Object.getOwnPropertyDescriptors;var Og=Object.getOwnPropertySymbols;var iC=Object.prototype.hasOwnProperty,rC=Object.prototype.propertyIsEnumerable;var Fg=(e,n,t)=>n in e?eC(e,n,{enumerable:!0,configurable:!0,writable:!0,value:t}):e[n]=t,v=(e,n)=>{for(var t in n||={})iC.call(n,t)&&Fg(e,t,n[t]);if(Og)for(var t of Og(n))rC.call(n,t)&&Fg(e,t,n[t]);return e},$=(e,n)=>tC(e,nC(n));var ve=(e,n,t)=>new Promise((i,r)=>{var o=l=>{try{s(t.next(l))}catch(c){r(c)}},a=l=>{try{s(t.throw(l))}catch(c){r(c)}},s=l=>l.done?i(l.value):Promise.resolve(l.value).then(o,a);s((t=t.apply(e,n)).next())});var na=[null],Qs=[!1],Yi=1,oC=null,Ze=Symbol("SIGNAL");function N(e){let n=na[0];return na[0]=e,n}function Xs(){return na[0]}var fi={version:0,lastCleanEpoch:0,dirty:!1,producers:void 0,producersTail:void 0,consumers:void 0,consumersTail:void 0,recomputing:!1,consumerAllowSignalWrites:!1,consumerIsAlwaysLive:!1,kind:"unknown",producerMustRecompute:()=>!1,producerRecomputeValue:()=>{},consumerMarkedDirty:()=>{},consumerOnSignalRead:()=>{}};function Gn(e){if(Qs[0])throw new Error("");let n=na[0];if(n===null)return;n.consumerOnSignalRead(e);let t=n.producersTail;if(t!==void 0&&t.producer===e)return;let i,r=n.recomputing;if(r&&(i=t!==void 0?t.nextProducer:n.producers,i!==void 0&&i.producer===e)){n.producersTail=i,i.lastReadVersion=e.version,i.knownValidAtEpoch=Yi;return}let o=e.consumersTail;if(o!==void 0&&o.consumer===n&&(!r||o.knownValidAtEpoch===Yi))return;let a=Hr(n),s={producer:e,consumer:n,nextProducer:i,prevConsumer:void 0,knownValidAtEpoch:Yi,lastReadVersion:e.version,nextConsumer:void 0};n.producersTail=s,t!==void 0?t.nextProducer=s:n.producers=s,a&&Vg(e,s)}function Pg(){Yi++}function pi(e){if(!(Hr(e)&&!e.dirty)&&!(!e.dirty&&e.lastCleanEpoch===Yi)){if(!e.producerMustRecompute(e)&&!Ur(e)){zr(e);return}e.producerRecomputeValue(e),zr(e)}}function Ou(e){if(e.consumers===void 0)return;let n=Qs[0];Qs[0]=!0;try{for(let t=e.consumers;t!==void 0;t=t.nextConsumer){let i=t.consumer;i.dirty||aC(i)}}finally{Qs[0]=n}}function Fu(){return na[0]?.consumerAllowSignalWrites!==!1}function aC(e){e.dirty=!0,Ou(e),e.consumerMarkedDirty?.(e)}function zr(e){e.dirty=!1,e.lastCleanEpoch=Yi}function qn(e){return e&&Lg(e),N(e)}function Lg(e){if(e.producersTail?.knownValidAtEpoch===Yi){let n=e.producers;for(;n!==void 0;)n.knownValidAtEpoch=null,n=n.nextProducer}e.producersTail=void 0,e.recomputing=!0}function hi(e,n){N(n),e&&jg(e)}function jg(e){e.recomputing=!1;let n=e.producersTail,t=n!==void 0?n.nextProducer:e.producers;if(t!==void 0){if(Hr(e))do t=Pu(t);while(t!==void 0);n!==void 0?n.nextProducer=void 0:e.producers=void 0}}function Ur(e){for(let n=e.producers;n!==void 0;n=n.nextProducer){let t=n.producer,i=n.lastReadVersion;if(i!==t.version||(pi(t),i!==t.version))return!0}return!1}function gi(e){if(Hr(e)){let n=e.producers;for(;n!==void 0;)n=Pu(n)}e.producers=void 0,e.producersTail=void 0,e.consumers=void 0,e.consumersTail=void 0}function Vg(e,n){let t=e.consumersTail,i=Hr(e);if(t!==void 0?(n.nextConsumer=t.nextConsumer,t.nextConsumer=n):(n.nextConsumer=void 0,e.consumers=n),n.prevConsumer=t,e.consumersTail=n,!i)for(let r=e.producers;r!==void 0;r=r.nextProducer)Vg(r.producer,r)}function Pu(e){let n=e.producer,t=e.nextProducer,i=e.nextConsumer,r=e.prevConsumer;if(e.nextConsumer=void 0,e.prevConsumer=void 0,i!==void 0?i.prevConsumer=r:n.consumersTail=r,r!==void 0)r.nextConsumer=i;else if(n.consumers=i,!Hr(n)){let o=n.producers;for(;o!==void 0;)o=Pu(o)}return t}function Hr(e){return e.consumerIsAlwaysLive||e.consumers!==void 0}function ia(e){oC?.(e)}function ra(e,n){return Object.is(e,n)}function oa(e,n){let t=Object.create(sC);t.computation=e,n!==void 0&&(t.equal=n);let i=()=>{if(pi(t),Gn(t),t.value===Jt)throw t.error;return t.value};return i[Ze]=t,ia(t),i}var Zi=Symbol("UNSET"),Qi=Symbol("COMPUTING"),Jt=Symbol("ERRORED"),sC=$(v({},fi),{value:Zi,dirty:!0,error:null,equal:ra,kind:"computed",producerMustRecompute(e){return e.value===Zi||e.value===Qi},producerRecomputeValue(e){if(e.value===Qi)throw new Error("");let n=e.value;e.value=Qi;let t=qn(e),i,r=!1;try{i=e.computation(),N(null),r=n!==Zi&&n!==Jt&&i!==Jt&&e.equal(n,i),e.error=null}catch(o){i=Jt,e.error=o}finally{hi(e,t)}if(r){e.value=n;return}e.value=i,e.version++}});function lC(){throw new Error}var Bg=lC;function zg(e){Bg(e)}function Lu(e){Bg=e}var cC=null;function ju(e,n){let t=Object.create($r);t.value=e,n!==void 0&&(t.equal=n);let i=()=>Ug(t);return i[Ze]=t,ia(t),[i,a=>bi(t,a),a=>Js(t,a)]}function Ug(e){return Gn(e),e.value}function bi(e,n){Fu()||zg(e),e.equal(e.value,n)||(e.value=n,dC(e))}function Js(e,n){Fu()||zg(e),bi(e,n(e.value))}var $r=$(v({},fi),{equal:ra,value:void 0,kind:"signal"});function dC(e){e.version++,Pg(),Ou(e),cC?.(e)}var Vu=$(v({},fi),{consumerIsAlwaysLive:!0,consumerAllowSignalWrites:!0,dirty:!0,kind:"effect"});function Bu(e){if(e.dirty=!1,e.version>0&&!Ur(e))return;e.version++;let n=qn(e);try{e.cleanup(),e.fn()}finally{hi(e,n)}}var zu=[void 0];function el(){return zu[0]}function Dn(e){let n=zu[0];return zu[0]=e,n}var Hg=Symbol("NotFound");function Gr(e){return e===Hg||e?.name==="\u0275NotFound"}function Uu(e,n,t){let i=Object.create(uC);i.source=e,i.computation=n,t!=null&&(i.equal=t);let o=()=>{if(pi(i),Gn(i),i.value===Jt)throw i.error;return i.value};return o[Ze]=i,ia(i),o}function Hu(e,n){pi(e),bi(e,n),zr(e),e.error=null}function $g(e,n){if(pi(e),e.value===Jt)throw e.error;Js(e,n),zr(e)}var uC=$(v({},fi),{value:Zi,dirty:!0,error:null,equal:ra,kind:"linkedSignal",producerMustRecompute(e){return e.value===Zi||e.value===Qi},producerRecomputeValue(e){if(e.value===Qi)throw new Error("");let n=e.value;e.value=Qi;let t=qn(e),i,r=!1;try{let o=e.source(),a=n!==Zi&&n!==Jt,s=a?{source:e.sourceValue,value:n}:void 0;i=e.computation(o,s),e.sourceValue=o,N(null),r=a&&i!==Jt&&e.equal(n,i),e.error=null}catch(o){i=Jt,e.error=o}finally{hi(e,t)}if(r){e.value=n;return}e.value=i,e.version++}});function Gg(e){let n=N(null);try{return e()}finally{N(n)}}function ie(e){return typeof e=="function"}function qr(e){let t=e(i=>{Error.call(i),i.stack=new Error().stack});return t.prototype=Object.create(Error.prototype),t.prototype.constructor=t,t}var tl=qr(e=>function(t){e(this),this.message=t?`${t.length} errors occurred during unsubscription:
${t.map((i,r)=>`${r+1}) ${i.toString()}`).join(`
  `)}`:"",this.name="UnsubscriptionError",this.errors=t});function Xi(e,n){if(e){let t=e.indexOf(n);0<=t&&e.splice(t,1)}}var pe=class e{constructor(n){this.initialTeardown=n,this.closed=!1,this._parentage=null,this._finalizers=null}unsubscribe(){let n;if(!this.closed){this.closed=!0;let{_parentage:t}=this;if(t)if(this._parentage=null,Array.isArray(t))for(let o of t)o.remove(this);else t.remove(this);let{initialTeardown:i}=this;if(ie(i))try{i()}catch(o){n=o instanceof tl?o.errors:[o]}let{_finalizers:r}=this;if(r){this._finalizers=null;for(let o of r)try{qg(o)}catch(a){n=n??[],a instanceof tl?n=[...n,...a.errors]:n.push(a)}}if(n)throw new tl(n)}}add(n){var t;if(n&&n!==this)if(this.closed)qg(n);else{if(n instanceof e){if(n.closed||n._hasParent(this))return;n._addParent(this)}(this._finalizers=(t=this._finalizers)!==null&&t!==void 0?t:[]).push(n)}}_hasParent(n){let{_parentage:t}=this;return t===n||Array.isArray(t)&&t.includes(n)}_addParent(n){let{_parentage:t}=this;this._parentage=Array.isArray(t)?(t.push(n),t):t?[t,n]:n}_removeParent(n){let{_parentage:t}=this;t===n?this._parentage=null:Array.isArray(t)&&Xi(t,n)}remove(n){let{_finalizers:t}=this;t&&Xi(t,n),n instanceof e&&n._removeParent(this)}};pe.EMPTY=(()=>{let e=new pe;return e.closed=!0,e})();var $u=pe.EMPTY;function nl(e){return e instanceof pe||e&&"closed"in e&&ie(e.remove)&&ie(e.add)&&ie(e.unsubscribe)}function qg(e){ie(e)?e():e.unsubscribe()}var pn={onUnhandledError:null,onStoppedNotification:null,Promise:void 0,useDeprecatedSynchronousErrorHandling:!1,useDeprecatedNextContext:!1};var Wr={setTimeout(e,n,...t){let{delegate:i}=Wr;return i?.setTimeout?i.setTimeout(e,n,...t):setTimeout(e,n,...t)},clearTimeout(e){let{delegate:n}=Wr;return(n?.clearTimeout||clearTimeout)(e)},delegate:void 0};function il(e){Wr.setTimeout(()=>{let{onUnhandledError:n}=pn;if(n)n(e);else throw e})}function aa(){}var Wg=Gu("C",void 0,void 0);function Kg(e){return Gu("E",void 0,e)}function Yg(e){return Gu("N",e,void 0)}function Gu(e,n,t){return{kind:e,value:n,error:t}}var Ji=null;function Kr(e){if(pn.useDeprecatedSynchronousErrorHandling){let n=!Ji;if(n&&(Ji={errorThrown:!1,error:null}),e(),n){let{errorThrown:t,error:i}=Ji;if(Ji=null,t)throw i}}else e()}function Zg(e){pn.useDeprecatedSynchronousErrorHandling&&Ji&&(Ji.errorThrown=!0,Ji.error=e)}var er=class extends pe{constructor(n){super(),this.isStopped=!1,n?(this.destination=n,nl(n)&&n.add(this)):this.destination=pC}static create(n,t,i){return new Wn(n,t,i)}next(n){this.isStopped?Wu(Yg(n),this):this._next(n)}error(n){this.isStopped?Wu(Kg(n),this):(this.isStopped=!0,this._error(n))}complete(){this.isStopped?Wu(Wg,this):(this.isStopped=!0,this._complete())}unsubscribe(){this.closed||(this.isStopped=!0,super.unsubscribe(),this.destination=null)}_next(n){this.destination.next(n)}_error(n){try{this.destination.error(n)}finally{this.unsubscribe()}}_complete(){try{this.destination.complete()}finally{this.unsubscribe()}}},mC=Function.prototype.bind;function qu(e,n){return mC.call(e,n)}var Ku=class{constructor(n){this.partialObserver=n}next(n){let{partialObserver:t}=this;if(t.next)try{t.next(n)}catch(i){rl(i)}}error(n){let{partialObserver:t}=this;if(t.error)try{t.error(n)}catch(i){rl(i)}else rl(n)}complete(){let{partialObserver:n}=this;if(n.complete)try{n.complete()}catch(t){rl(t)}}},Wn=class extends er{constructor(n,t,i){super();let r;if(ie(n)||!n)r={next:n??void 0,error:t??void 0,complete:i??void 0};else{let o;this&&pn.useDeprecatedNextContext?(o=Object.create(n),o.unsubscribe=()=>this.unsubscribe(),r={next:n.next&&qu(n.next,o),error:n.error&&qu(n.error,o),complete:n.complete&&qu(n.complete,o)}):r=n}this.destination=new Ku(r)}};function rl(e){pn.useDeprecatedSynchronousErrorHandling?Zg(e):il(e)}function fC(e){throw e}function Wu(e,n){let{onStoppedNotification:t}=pn;t&&Wr.setTimeout(()=>t(e,n))}var pC={closed:!0,next:aa,error:fC,complete:aa};var Yr=typeof Symbol=="function"&&Symbol.observable||"@@observable";function Bt(e){return e}function ol(...e){return Yu(e)}function Yu(e){return e.length===0?Bt:e.length===1?e[0]:function(t){return e.reduce((i,r)=>r(i),t)}}var Y=class e{constructor(n){n&&(this._subscribe=n)}lift(n){let t=new e;return t.source=this,t.operator=n,t}subscribe(n,t,i){let r=gC(n)?n:new Wn(n,t,i);return Kr(()=>{let{operator:o,source:a}=this;r.add(o?o.call(r,a):a?this._subscribe(r):this._trySubscribe(r))}),r}_trySubscribe(n){try{return this._subscribe(n)}catch(t){n.error(t)}}forEach(n,t){return t=Qg(t),new t((i,r)=>{let o=new Wn({next:a=>{try{n(a)}catch(s){r(s),o.unsubscribe()}},error:r,complete:i});this.subscribe(o)})}_subscribe(n){var t;return(t=this.source)===null||t===void 0?void 0:t.subscribe(n)}[Yr](){return this}pipe(...n){return Yu(n)(this)}toPromise(n){return n=Qg(n),new n((t,i)=>{let r;this.subscribe(o=>r=o,o=>i(o),()=>t(r))})}};Y.create=e=>new Y(e);function Qg(e){var n;return(n=e??pn.Promise)!==null&&n!==void 0?n:Promise}function hC(e){return e&&ie(e.next)&&ie(e.error)&&ie(e.complete)}function gC(e){return e&&e instanceof er||hC(e)&&nl(e)}function bC(e){return ie(e?.lift)}function ce(e){return n=>{if(bC(n))return n.lift(function(t){try{return e(t,this)}catch(i){this.error(i)}});throw new TypeError("Unable to lift unknown Observable type")}}function me(e,n,t,i,r){return new Zu(e,n,t,i,r)}var Zu=class extends er{constructor(n,t,i,r,o,a){super(n),this.onFinalize=o,this.shouldUnsubscribe=a,this._next=t?function(s){try{t(s)}catch(l){n.error(l)}}:super._next,this._error=r?function(s){try{r(s)}catch(l){n.error(l)}finally{this.unsubscribe()}}:super._error,this._complete=i?function(){try{i()}catch(s){n.error(s)}finally{this.unsubscribe()}}:super._complete}unsubscribe(){var n;if(!this.shouldUnsubscribe||this.shouldUnsubscribe()){let{closed:t}=this;super.unsubscribe(),!t&&((n=this.onFinalize)===null||n===void 0||n.call(this))}}};var Xg=qr(e=>function(){e(this),this.name="ObjectUnsubscribedError",this.message="object unsubscribed"});var k=class extends Y{constructor(){super(),this.closed=!1,this.currentObservers=null,this.observers=[],this.isStopped=!1,this.hasError=!1,this.thrownError=null}lift(n){let t=new al(this,this);return t.operator=n,t}_throwIfClosed(){if(this.closed)throw new Xg}next(n){Kr(()=>{if(this._throwIfClosed(),!this.isStopped){this.currentObservers||(this.currentObservers=Array.from(this.observers));for(let t of this.currentObservers)t.next(n)}})}error(n){Kr(()=>{if(this._throwIfClosed(),!this.isStopped){this.hasError=this.isStopped=!0,this.thrownError=n;let{observers:t}=this;for(;t.length;)t.shift().error(n)}})}complete(){Kr(()=>{if(this._throwIfClosed(),!this.isStopped){this.isStopped=!0;let{observers:n}=this;for(;n.length;)n.shift().complete()}})}unsubscribe(){this.isStopped=this.closed=!0,this.observers=this.currentObservers=null}get observed(){var n;return((n=this.observers)===null||n===void 0?void 0:n.length)>0}_trySubscribe(n){return this._throwIfClosed(),super._trySubscribe(n)}_subscribe(n){return this._throwIfClosed(),this._checkFinalizedStatuses(n),this._innerSubscribe(n)}_innerSubscribe(n){let{hasError:t,isStopped:i,observers:r}=this;return t||i?$u:(this.currentObservers=null,r.push(n),new pe(()=>{this.currentObservers=null,Xi(r,n)}))}_checkFinalizedStatuses(n){let{hasError:t,thrownError:i,isStopped:r}=this;t?n.error(i):r&&n.complete()}asObservable(){let n=new Y;return n.source=this,n}};k.create=(e,n)=>new al(e,n);var al=class extends k{constructor(n,t){super(),this.destination=n,this.source=t}next(n){var t,i;(i=(t=this.destination)===null||t===void 0?void 0:t.next)===null||i===void 0||i.call(t,n)}error(n){var t,i;(i=(t=this.destination)===null||t===void 0?void 0:t.error)===null||i===void 0||i.call(t,n)}complete(){var n,t;(t=(n=this.destination)===null||n===void 0?void 0:n.complete)===null||t===void 0||t.call(n)}_subscribe(n){var t,i;return(i=(t=this.source)===null||t===void 0?void 0:t.subscribe(n))!==null&&i!==void 0?i:$u}};var nt=class extends k{constructor(n){super(),this._value=n}get value(){return this.getValue()}_subscribe(n){let t=super._subscribe(n);return!t.closed&&n.next(this._value),t}getValue(){let{hasError:n,thrownError:t,_value:i}=this;if(n)throw t;return this._throwIfClosed(),i}next(n){super.next(this._value=n)}};var sa={now(){return(sa.delegate||Date).now()},delegate:void 0};var sl=class extends k{constructor(n=1/0,t=1/0,i=sa){super(),this._bufferSize=n,this._windowTime=t,this._timestampProvider=i,this._buffer=[],this._infiniteTimeWindow=!0,this._infiniteTimeWindow=t===1/0,this._bufferSize=Math.max(1,n),this._windowTime=Math.max(1,t)}next(n){let{isStopped:t,_buffer:i,_infiniteTimeWindow:r,_timestampProvider:o,_windowTime:a}=this;t||(i.push(n),!r&&i.push(o.now()+a)),this._trimBuffer(),super.next(n)}_subscribe(n){this._throwIfClosed(),this._trimBuffer();let t=this._innerSubscribe(n),{_infiniteTimeWindow:i,_buffer:r}=this,o=r.slice();for(let a=0;a<o.length&&!n.closed;a+=i?1:2)n.next(o[a]);return this._checkFinalizedStatuses(n),t}_trimBuffer(){let{_bufferSize:n,_timestampProvider:t,_buffer:i,_infiniteTimeWindow:r}=this,o=(r?1:2)*n;if(n<1/0&&o<i.length&&i.splice(0,i.length-o),!r){let a=t.now(),s=0;for(let l=1;l<i.length&&i[l]<=a;l+=2)s=l;s&&i.splice(0,s+1)}}};var ll=class extends pe{constructor(n,t){super()}schedule(n,t=0){return this}};var la={setInterval(e,n,...t){let{delegate:i}=la;return i?.setInterval?i.setInterval(e,n,...t):setInterval(e,n,...t)},clearInterval(e){let{delegate:n}=la;return(n?.clearInterval||clearInterval)(e)},delegate:void 0};var cl=class extends ll{constructor(n,t){super(n,t),this.scheduler=n,this.work=t,this.pending=!1}schedule(n,t=0){var i;if(this.closed)return this;this.state=n;let r=this.id,o=this.scheduler;return r!=null&&(this.id=this.recycleAsyncId(o,r,t)),this.pending=!0,this.delay=t,this.id=(i=this.id)!==null&&i!==void 0?i:this.requestAsyncId(o,this.id,t),this}requestAsyncId(n,t,i=0){return la.setInterval(n.flush.bind(n,this),i)}recycleAsyncId(n,t,i=0){if(i!=null&&this.delay===i&&this.pending===!1)return t;t!=null&&la.clearInterval(t)}execute(n,t){if(this.closed)return new Error("executing a cancelled action");this.pending=!1;let i=this._execute(n,t);if(i)return i;this.pending===!1&&this.id!=null&&(this.id=this.recycleAsyncId(this.scheduler,this.id,null))}_execute(n,t){let i=!1,r;try{this.work(n)}catch(o){i=!0,r=o||new Error("Scheduled action threw falsy error")}if(i)return this.unsubscribe(),r}unsubscribe(){if(!this.closed){let{id:n,scheduler:t}=this,{actions:i}=t;this.work=this.state=this.scheduler=null,this.pending=!1,Xi(i,this),n!=null&&(this.id=this.recycleAsyncId(t,n,null)),this.delay=null,super.unsubscribe()}}};var Zr=class e{constructor(n,t=e.now){this.schedulerActionCtor=n,this.now=t}schedule(n,t=0,i){return new this.schedulerActionCtor(this,n).schedule(i,t)}};Zr.now=sa.now;var dl=class extends Zr{constructor(n,t=Zr.now){super(n,t),this.actions=[],this._active=!1}flush(n){let{actions:t}=this;if(this._active){t.push(n);return}let i;this._active=!0;do if(i=n.execute(n.state,n.delay))break;while(n=t.shift());if(this._active=!1,i){for(;n=t.shift();)n.unsubscribe();throw i}}};var Jg=new dl(cl);var ze=new Y(e=>e.complete());function eb(e){return e&&ie(e.schedule)}function Qu(e){return e[e.length-1]}function ul(e){return ie(Qu(e))?e.pop():void 0}function In(e){return eb(Qu(e))?e.pop():void 0}function tb(e,n){return typeof Qu(e)=="number"?e.pop():n}function ib(e,n,t,i){function r(o){return o instanceof t?o:new t(function(a){a(o)})}return new(t||(t=Promise))(function(o,a){function s(d){try{c(i.next(d))}catch(m){a(m)}}function l(d){try{c(i.throw(d))}catch(m){a(m)}}function c(d){d.done?o(d.value):r(d.value).then(s,l)}c((i=i.apply(e,n||[])).next())})}function nb(e){var n=typeof Symbol=="function"&&Symbol.iterator,t=n&&e[n],i=0;if(t)return t.call(e);if(e&&typeof e.length=="number")return{next:function(){return e&&i>=e.length&&(e=void 0),{value:e&&e[i++],done:!e}}};throw new TypeError(n?"Object is not iterable.":"Symbol.iterator is not defined.")}function tr(e){return this instanceof tr?(this.v=e,this):new tr(e)}function rb(e,n,t){if(!Symbol.asyncIterator)throw new TypeError("Symbol.asyncIterator is not defined.");var i=t.apply(e,n||[]),r,o=[];return r=Object.create((typeof AsyncIterator=="function"?AsyncIterator:Object).prototype),s("next"),s("throw"),s("return",a),r[Symbol.asyncIterator]=function(){return this},r;function a(f){return function(h){return Promise.resolve(h).then(f,m)}}function s(f,h){i[f]&&(r[f]=function(g){return new Promise(function(D,P){o.push([f,g,D,P])>1||l(f,g)})},h&&(r[f]=h(r[f])))}function l(f,h){try{c(i[f](h))}catch(g){p(o[0][3],g)}}function c(f){f.value instanceof tr?Promise.resolve(f.value.v).then(d,m):p(o[0][2],f)}function d(f){l("next",f)}function m(f){l("throw",f)}function p(f,h){f(h),o.shift(),o.length&&l(o[0][0],o[0][1])}}function ob(e){if(!Symbol.asyncIterator)throw new TypeError("Symbol.asyncIterator is not defined.");var n=e[Symbol.asyncIterator],t;return n?n.call(e):(e=typeof nb=="function"?nb(e):e[Symbol.iterator](),t={},i("next"),i("throw"),i("return"),t[Symbol.asyncIterator]=function(){return this},t);function i(o){t[o]=e[o]&&function(a){return new Promise(function(s,l){a=e[o](a),r(s,l,a.done,a.value)})}}function r(o,a,s,l){Promise.resolve(l).then(function(c){o({value:c,done:s})},a)}}var ml=(e=>e&&typeof e.length=="number"&&typeof e!="function");function fl(e){return ie(e?.then)}function pl(e){return ie(e[Yr])}function hl(e){return Symbol.asyncIterator&&ie(e?.[Symbol.asyncIterator])}function gl(e){return new TypeError(`You provided ${e!==null&&typeof e=="object"?"an invalid object":`'${e}'`} where a stream was expected. You can provide an Observable, Promise, ReadableStream, Array, AsyncIterable, or Iterable.`)}function vC(){return typeof Symbol!="function"||!Symbol.iterator?"@@iterator":Symbol.iterator}var bl=vC();function vl(e){return ie(e?.[bl])}function yl(e){return rb(this,arguments,function*(){let t=e.getReader();try{for(;;){let{value:i,done:r}=yield tr(t.read());if(r)return yield tr(void 0);yield yield tr(i)}}finally{t.releaseLock()}})}function _l(e){return ie(e?.getReader)}function Pe(e){if(e instanceof Y)return e;if(e!=null){if(pl(e))return yC(e);if(ml(e))return _C(e);if(fl(e))return xC(e);if(hl(e))return ab(e);if(vl(e))return wC(e);if(_l(e))return SC(e)}throw gl(e)}function yC(e){return new Y(n=>{let t=e[Yr]();if(ie(t.subscribe))return t.subscribe(n);throw new TypeError("Provided object does not correctly implement Symbol.observable")})}function _C(e){return new Y(n=>{for(let t=0;t<e.length&&!n.closed;t++)n.next(e[t]);n.complete()})}function xC(e){return new Y(n=>{e.then(t=>{n.closed||(n.next(t),n.complete())},t=>n.error(t)).then(null,il)})}function wC(e){return new Y(n=>{for(let t of e)if(n.next(t),n.closed)return;n.complete()})}function ab(e){return new Y(n=>{CC(e,n).catch(t=>n.error(t))})}function SC(e){return ab(yl(e))}function CC(e,n){var t,i,r,o;return ib(this,void 0,void 0,function*(){try{for(t=ob(e);i=yield t.next(),!i.done;){let a=i.value;if(n.next(a),n.closed)return}}catch(a){r={error:a}}finally{try{i&&!i.done&&(o=t.return)&&(yield o.call(t))}finally{if(r)throw r.error}}n.complete()})}function kt(e,n,t,i=0,r=!1){let o=n.schedule(function(){t(),r?e.add(this.schedule(null,i)):this.unsubscribe()},i);if(e.add(o),!r)return o}function xl(e,n=0){return ce((t,i)=>{t.subscribe(me(i,r=>kt(i,e,()=>i.next(r),n),()=>kt(i,e,()=>i.complete(),n),r=>kt(i,e,()=>i.error(r),n)))})}function wl(e,n=0){return ce((t,i)=>{i.add(e.schedule(()=>t.subscribe(i),n))})}function sb(e,n){return Pe(e).pipe(wl(n),xl(n))}function lb(e,n){return Pe(e).pipe(wl(n),xl(n))}function cb(e,n){return new Y(t=>{let i=0;return n.schedule(function(){i===e.length?t.complete():(t.next(e[i++]),t.closed||this.schedule())})})}function db(e,n){return new Y(t=>{let i;return kt(t,n,()=>{i=e[bl](),kt(t,n,()=>{let r,o;try{({value:r,done:o}=i.next())}catch(a){t.error(a);return}o?t.complete():t.next(r)},0,!0)}),()=>ie(i?.return)&&i.return()})}function Sl(e,n){if(!e)throw new Error("Iterable cannot be null");return new Y(t=>{kt(t,n,()=>{let i=e[Symbol.asyncIterator]();kt(t,n,()=>{i.next().then(r=>{r.done?t.complete():t.next(r.value)})},0,!0)})})}function ub(e,n){return Sl(yl(e),n)}function mb(e,n){if(e!=null){if(pl(e))return sb(e,n);if(ml(e))return cb(e,n);if(fl(e))return lb(e,n);if(hl(e))return Sl(e,n);if(vl(e))return db(e,n);if(_l(e))return ub(e,n)}throw gl(e)}function Ve(e,n){return n?mb(e,n):Pe(e)}function H(...e){let n=In(e);return Ve(e,n)}function ca(e,n){let t=ie(e)?e:()=>e,i=r=>r.error(t());return new Y(n?r=>n.schedule(i,0,r):i)}function Cl(e){return!!e&&(e instanceof Y||ie(e.lift)&&ie(e.subscribe))}var nr=qr(e=>function(){e(this),this.name="EmptyError",this.message="no elements in sequence"});function z(e,n){return ce((t,i)=>{let r=0;t.subscribe(me(i,o=>{i.next(e.call(n,o,r++))}))})}var{isArray:EC}=Array;function DC(e,n){return EC(n)?e(...n):e(n)}function El(e){return z(n=>DC(e,n))}var{isArray:IC}=Array,{getPrototypeOf:MC,prototype:NC,keys:TC}=Object;function Dl(e){if(e.length===1){let n=e[0];if(IC(n))return{args:n,keys:null};if(kC(n)){let t=TC(n);return{args:t.map(i=>n[i]),keys:t}}}return{args:e,keys:null}}function kC(e){return e&&typeof e=="object"&&MC(e)===NC}function Il(e,n){return e.reduce((t,i,r)=>(t[i]=n[r],t),{})}function Qr(...e){let n=In(e),t=ul(e),{args:i,keys:r}=Dl(e);if(i.length===0)return Ve([],n);let o=new Y(AC(i,n,r?a=>Il(r,a):Bt));return t?o.pipe(El(t)):o}function AC(e,n,t=Bt){return i=>{fb(n,()=>{let{length:r}=e,o=new Array(r),a=r,s=r;for(let l=0;l<r;l++)fb(n,()=>{let c=Ve(e[l],n),d=!1;c.subscribe(me(i,m=>{o[l]=m,d||(d=!0,s--),s||i.next(t(o.slice()))},()=>{--a||i.complete()}))},i)},i)}}function fb(e,n,t){e?kt(t,e,n):n()}function pb(e,n,t,i,r,o,a,s){let l=[],c=0,d=0,m=!1,p=()=>{m&&!l.length&&!c&&n.complete()},f=g=>c<i?h(g):l.push(g),h=g=>{o&&n.next(g),c++;let D=!1;Pe(t(g,d++)).subscribe(me(n,P=>{r?.(P),o?f(P):n.next(P)},()=>{D=!0},void 0,()=>{if(D)try{for(c--;l.length&&c<i;){let P=l.shift();a?kt(n,a,()=>h(P)):h(P)}p()}catch(P){n.error(P)}}))};return e.subscribe(me(n,f,()=>{m=!0,p()})),()=>{s?.()}}function xt(e,n,t=1/0){return ie(n)?xt((i,r)=>z((o,a)=>n(i,o,r,a))(Pe(e(i,r))),t):(typeof n=="number"&&(t=n),ce((i,r)=>pb(i,r,e,t)))}function Ml(e=1/0){return xt(Bt,e)}function hb(){return Ml(1)}function vi(...e){return hb()(Ve(e,In(e)))}function da(e){return new Y(n=>{Pe(e()).subscribe(n)})}function ua(...e){let n=ul(e),{args:t,keys:i}=Dl(e),r=new Y(o=>{let{length:a}=t;if(!a){o.complete();return}let s=new Array(a),l=a,c=a;for(let d=0;d<a;d++){let m=!1;Pe(t[d]).subscribe(me(o,p=>{m||(m=!0,c--),s[d]=p},()=>l--,void 0,()=>{(!l||!m)&&(c||o.next(i?Il(i,s):s),o.complete())}))}});return n?r.pipe(El(n)):r}function ir(...e){let n=In(e),t=tb(e,1/0),i=e;return i.length?i.length===1?Pe(i[0]):Ml(t)(Ve(i,n)):ze}function Ae(e,n){return ce((t,i)=>{let r=0;t.subscribe(me(i,o=>e.call(n,o,r++)&&i.next(o)))})}function yi(e){return ce((n,t)=>{let i=null,r=!1,o;i=n.subscribe(me(t,void 0,void 0,a=>{o=Pe(e(a,yi(e)(n))),i?(i.unsubscribe(),i=null,o.subscribe(t)):r=!0})),r&&(i.unsubscribe(),i=null,o.subscribe(t))})}function Xr(e,n){return ie(n)?xt(e,n,1):xt(e,1)}function rr(e,n=Jg){return ce((t,i)=>{let r=null,o=null,a=null,s=()=>{if(r){r.unsubscribe(),r=null;let c=o;o=null,i.next(c)}};function l(){let c=a+e,d=n.now();if(d<c){r=this.schedule(void 0,c-d),i.add(r);return}s()}t.subscribe(me(i,c=>{o=c,a=n.now(),r||(r=n.schedule(l,e),i.add(r))},()=>{s(),i.complete()},void 0,()=>{o=r=null}))})}function gb(e){return ce((n,t)=>{let i=!1;n.subscribe(me(t,r=>{i=!0,t.next(r)},()=>{i||t.next(e),t.complete()}))})}function At(e){return e<=0?()=>ze:ce((n,t)=>{let i=0;n.subscribe(me(t,r=>{++i<=e&&(t.next(r),e<=i&&t.complete())}))})}function Xu(e,n=Bt){return e=e??RC,ce((t,i)=>{let r,o=!0;t.subscribe(me(i,a=>{let s=n(a);(o||!e(r,s))&&(o=!1,r=s,i.next(a))}))})}function RC(e,n){return e===n}function bb(e=OC){return ce((n,t)=>{let i=!1;n.subscribe(me(t,r=>{i=!0,t.next(r)},()=>i?t.complete():t.error(e())))})}function OC(){return new nr}function or(e){return ce((n,t)=>{try{n.subscribe(t)}finally{t.add(e)}})}function Kn(e,n){let t=arguments.length>=2;return i=>i.pipe(e?Ae((r,o)=>e(r,o,i)):Bt,At(1),t?gb(n):bb(()=>new nr))}function Nl(e){return e<=0?()=>ze:ce((n,t)=>{let i=[];n.subscribe(me(t,r=>{i.push(r),e<i.length&&i.shift()},()=>{for(let r of i)t.next(r);t.complete()},void 0,()=>{i=null}))})}function Ju(){return ce((e,n)=>{let t,i=!1;e.subscribe(me(n,r=>{let o=t;t=r,i&&n.next([o,r]),i=!0}))})}function ma(e={}){let{connector:n=()=>new k,resetOnError:t=!0,resetOnComplete:i=!0,resetOnRefCountZero:r=!0}=e;return o=>{let a,s,l,c=0,d=!1,m=!1,p=()=>{s?.unsubscribe(),s=void 0},f=()=>{p(),a=l=void 0,d=m=!1},h=()=>{let g=a;f(),g?.unsubscribe()};return ce((g,D)=>{c++,!m&&!d&&p();let P=l=l??n();D.add(()=>{c--,c===0&&!m&&!d&&(s=em(h,r))}),P.subscribe(D),!a&&c>0&&(a=new Wn({next:w=>P.next(w),error:w=>{m=!0,p(),s=em(f,t,w),P.error(w)},complete:()=>{d=!0,p(),s=em(f,i),P.complete()}}),Pe(g).subscribe(a))})(o)}}function em(e,n,...t){if(n===!0){e();return}if(n===!1)return;let i=new Wn({next:()=>{i.unsubscribe(),e()}});return Pe(n(...t)).subscribe(i)}function tm(e,n,t){let i,r=!1;return e&&typeof e=="object"?{bufferSize:i=1/0,windowTime:n=1/0,refCount:r=!1,scheduler:t}=e:i=e??1/0,ma({connector:()=>new sl(i,n,t),resetOnError:!0,resetOnComplete:!1,resetOnRefCountZero:r})}function fa(e){return Ae((n,t)=>e<=t)}function dt(...e){let n=In(e);return ce((t,i)=>{(n?vi(e,t,n):vi(e,t)).subscribe(i)})}function ut(e,n){return ce((t,i)=>{let r=null,o=0,a=!1,s=()=>a&&!r&&i.complete();t.subscribe(me(i,l=>{r?.unsubscribe();let c=0,d=o++;Pe(e(l,d)).subscribe(r=me(i,m=>i.next(n?n(l,m,d,c++):m),()=>{r=null,s()}))},()=>{a=!0,s()}))})}function Qe(e){return ce((n,t)=>{Pe(e).subscribe(me(t,()=>t.complete(),aa)),!t.closed&&n.subscribe(t)})}function ot(e,n,t){let i=ie(e)||n||t?{next:e,error:n,complete:t}:e;return i?ce((r,o)=>{var a;(a=i.subscribe)===null||a===void 0||a.call(i);let s=!0;r.subscribe(me(o,l=>{var c;(c=i.next)===null||c===void 0||c.call(i,l),o.next(l)},()=>{var l;s=!1,(l=i.complete)===null||l===void 0||l.call(i),o.complete()},l=>{var c;s=!1,(c=i.error)===null||c===void 0||c.call(i,l),o.error(l)},()=>{var l,c;s&&((l=i.unsubscribe)===null||l===void 0||l.call(i)),(c=i.finalize)===null||c===void 0||c.call(i)}))}):Bt}var bm="https://angular.dev/best-practices/security#preventing-cross-site-scripting-xss",E=class extends Error{code;constructor(n,t){super(hn(n,t)),this.code=n}};function FC(e){return`NG0${Math.abs(e)}`}function hn(e,n){return`${FC(e)}${n?": "+n:""}`}function Ne(e){for(let n in e)if(e[n]===Ne)return n;throw Error("")}function Sb(e,n){for(let t in n)Object.hasOwn(n,t)&&!Object.hasOwn(e,t)&&(e[t]=n[t])}function ya(e){if(typeof e=="string")return e;if(Array.isArray(e))return`[${e.map(ya).join(", ")}]`;if(e==null)return""+e;let n=e.overriddenName||e.name;if(n)return`${n}`;let t=e.toString();if(t==null)return""+t;let i=t.indexOf(`
`);return i>=0?t.slice(0,i):t}function Pl(e,n){return e?n?`${e} ${n}`:e:n||""}var PC=Ne({__forward_ref__:Ne});function en(e){return e.__forward_ref__=en,e}function mt(e){return vm(e)?e():e}function vm(e){return typeof e=="function"&&Object.hasOwn(e,PC)&&e.__forward_ref__===en}function oe(e){return{token:e.token,providedIn:e.providedIn||null,factory:e.factory,value:void 0}}function fe(e){return{providers:e.providers||[],imports:e.imports||[]}}function _a(e){return LC(e,Ll)}function ym(e){return _a(e)!==null}function LC(e,n){return Object.hasOwn(e,n)&&e[n]||null}function jC(e){let n=e?.[Ll]??null;return n||null}function im(e){return e&&Object.hasOwn(e,kl)?e[kl]:null}var Ll=Ne({\u0275prov:Ne}),kl=Ne({\u0275inj:Ne}),_=class{_desc;ngMetadataName="InjectionToken";\u0275prov;constructor(n,t){this._desc=n,this.\u0275prov=void 0,typeof t=="number"?this.__NG_ELEMENT_ID__=t:t!==void 0&&(this.\u0275prov=oe({token:this,providedIn:t.providedIn||"root",factory:t.factory}))}get multi(){return this}toString(){return`InjectionToken ${this._desc}`}};function _m(e){return e&&!!e.\u0275providers}var xa=Ne({\u0275cmp:Ne}),wa=Ne({\u0275dir:Ne}),xm=Ne({\u0275pipe:Ne}),wm=Ne({\u0275mod:Ne}),ga=Ne({\u0275fac:Ne}),dr=Ne({__NG_ELEMENT_ID__:Ne}),vb=Ne({__NG_ENV_ID__:Ne});function Cb(e){return Vl(e,"@NgModule"),e[wm]||null}function Si(e){return Vl(e,"@Component"),e[xa]||null}function jl(e){return Vl(e,"@Directive"),e[wa]||null}function Eb(e){return Vl(e,"@Pipe"),e[xm]||null}function Vl(e,n){if(e==null)throw new E(-919,!1)}function to(e){return typeof e=="string"?e:e==null?"":String(e)}var Db=Ne({ngErrorCode:Ne}),VC=Ne({ngErrorMessage:Ne}),BC=Ne({ngTokenPath:Ne});function Sm(e,n){return Ib("",-200,n)}function Bl(e,n){throw new E(-201,!1)}function Ib(e,n,t){let i=new E(n,e);return i[Db]=n,i[VC]=e,t&&(i[BC]=t),i}function zC(e){return e[Db]}var rm;function Mb(){return rm}function wt(e){let n=rm;return rm=e,n}function Cm(e,n,t){let i=_a(e);if(i&&i.providedIn=="root")return i.value===void 0?i.value=i.factory():i.value;if(t&8)return null;if(n!==void 0)return n;Bl(e,"")}var Ci=globalThis;var UC={},ar=UC,HC="__NG_DI_FLAG__",om=class{injector;constructor(n){this.injector=n}retrieve(n,t){let i=sr(t)||0;try{return this.injector.get(n,i&8?null:ar,i)}catch(r){if(Gr(r))return r;throw r}}};function $C(e,n=0){let t=el();if(t===void 0)throw new E(-203,!1);if(t===null)return Cm(e,void 0,n);{let i=GC(n),r=t.retrieve(e,i);if(Gr(r)){if(i.optional)return null;throw r}return r}}function F(e,n=0){return(Mb()||$C)(mt(e),n)}function u(e,n){return F(e,sr(n))}function sr(e){return typeof e>"u"||typeof e=="number"?e:0|(e.optional&&8)|(e.host&&1)|(e.self&&2)|(e.skipSelf&&4)}function GC(e){return{optional:!!(e&8),host:!!(e&1),self:!!(e&2),skipSelf:!!(e&4)}}function am(e){let n=[];for(let t=0;t<e.length;t++){let i=mt(e[t]);if(Array.isArray(i)){if(i.length===0)throw new E(900,!1);let r,o=0;for(let a=0;a<i.length;a++){let s=i[a],l=qC(s);typeof l=="number"?l===-1?r=s.token:o|=l:r=s}n.push(F(r,o))}else n.push(F(i))}return n}function qC(e){return e[HC]}function xi(e,n){let t=Object.hasOwn(e,ga);return t?e[ga]:null}function Nb(e,n,t){if(e.length!==n.length)return!1;for(let i=0;i<e.length;i++){let r=e[i],o=n[i];if(t&&(r=t(r),o=t(o)),o!==r)return!1}return!0}function Tb(e){return e.flat(Number.POSITIVE_INFINITY)}function zl(e,n){e.forEach(t=>Array.isArray(t)?zl(t,n):n(t))}function Em(e,n,t){n>=e.length?e.push(t):e.splice(n,0,t)}function Sa(e,n){return n>=e.length-1?e.pop():e.splice(n,1)[0]}function kb(e,n){let t=[];for(let i=0;i<e;i++)t.push(n);return t}function Ab(e,n,t,i){let r=e.length;if(r==n)e.push(t,i);else if(r===1)e.push(i,e[0]),e[0]=t;else{for(r--,e.push(e[r-1],e[r]);r>n;){let o=r-2;e[r]=e[o],r--}e[n]=t,e[n+1]=i}}function Ul(e,n,t){let i=no(e,n);return i>=0?e[i|1]=t:(i=~i,Ab(e,i,n,t)),i}function Hl(e,n){let t=no(e,n);if(t>=0)return e[t|1]}function no(e,n){return WC(e,n,1)}function WC(e,n,t){let i=0,r=e.length>>t;for(;r!==i;){let o=i+(r-i>>1),a=e[o<<t];if(n===a)return o<<t;a>n?r=o:i=o+1}return~(r<<t)}var Ei={},gt=[],io=new _(""),Dm=new _("",-1),Im=new _(""),eo=class{get(n,t=ar){if(t===ar){let r=Ib("",-201);throw r.name="\u0275NotFound",r}return t}};function Di(e){return{\u0275providers:e}}function Rb(...e){return{\u0275providers:Mm(!0,e),\u0275fromNgModule:!0}}function Mm(e,...n){let t=[],i=new Set,r,o=a=>{t.push(a)};return zl(n,a=>{let s=a;Al(s,o,[],i)&&(r||=[],r.push(s))}),r!==void 0&&Ob(r,o),t}function Ob(e,n){for(let t=0;t<e.length;t++){let{ngModule:i,providers:r}=e[t];Nm(r,o=>{n(o,i)})}}function Al(e,n,t,i){if(e=mt(e),!e)return!1;let r=null,o=im(e),a=!o&&Si(e);if(!o&&!a){let l=e.ngModule;if(o=im(l),o)r=l;else return!1}else{if(a&&!a.standalone)return!1;r=e}let s=i.has(r);if(a){if(s)return!1;if(i.add(r),a.dependencies){let l=typeof a.dependencies=="function"?a.dependencies():a.dependencies;for(let c of l)Al(c,n,t,i)}}else if(o){if(o.imports!=null&&!s){i.add(r);let c;zl(o.imports,d=>{Al(d,n,t,i)&&(c||=[],c.push(d))}),c!==void 0&&Ob(c,n)}if(!s){let c=xi(r)||(()=>new r);n({provide:r,useFactory:c,deps:gt},r),n({provide:Im,useValue:r,multi:!0},r),n({provide:io,useValue:()=>F(r),multi:!0},r)}let l=o.providers;if(l!=null&&!s){let c=e;Nm(l,d=>{n(d,c)})}}else return!1;return r!==e&&e.providers!==void 0}function Nm(e,n){for(let t of e)_m(t)&&(t=t.\u0275providers),Array.isArray(t)?Nm(t,n):n(t)}var KC=Ne({provide:String,useValue:Ne});function Fb(e){return e!==null&&typeof e=="object"&&KC in e}function YC(e){return!!(e&&e.useExisting)}function ZC(e){return!!(e&&e.useFactory)}function lr(e){return typeof e=="function"}function Pb(e){return!!e.useClass}var Ca=new _(""),Tl={},yb={},nm;function ro(){return nm===void 0&&(nm=new eo),nm}var Ge=class{},cr=class extends Ge{parent;source;scopes;records=new Map;_ngOnDestroyHooks=new Set;_onDestroyHooks=[];get destroyed(){return this._destroyed}_destroyed=!1;injectorDefTypes;constructor(n,t,i,r){super(),this.parent=t,this.source=i,this.scopes=r,lm(n,a=>this.processProvider(a)),this.records.set(Dm,Jr(void 0,this)),r.has("environment")&&this.records.set(Ge,Jr(void 0,this));let o=this.records.get(Ca);o!=null&&typeof o.value=="string"&&this.scopes.add(o.value),this.injectorDefTypes=new Set(this.get(Im,gt,{self:!0}))}retrieve(n,t){let i=sr(t)||0;try{return this.get(n,ar,i)}catch(r){if(Gr(r))return r;throw r}}destroy(){pa(this),this._destroyed=!0;let n=N(null);try{for(let i of this._ngOnDestroyHooks)i.ngOnDestroy();let t=this._onDestroyHooks;this._onDestroyHooks=[];for(let i of t)i()}finally{this.records.clear(),this._ngOnDestroyHooks.clear(),this.injectorDefTypes.clear(),N(n)}}onDestroy(n){return pa(this),this._onDestroyHooks.push(n),()=>this.removeOnDestroy(n)}runInContext(n){pa(this);let t=Dn(this),i=wt(void 0),r;try{return n()}finally{Dn(t),wt(i)}}get(n,t=ar,i){if(pa(this),Object.hasOwn(n,vb))return n[vb](this);let r=sr(i),o,a=Dn(this),s=wt(void 0);try{if(!(r&4)){let c=this.records.get(n);if(c===void 0){let d=tE(n)&&_a(n);d&&this.injectableDefInScope(d)?c=Jr(sm(n),Tl):c=null,this.records.set(n,c)}if(c!=null)return this.hydrate(n,c,r)}let l=r&2?ro():this.parent;return t=r&8&&t===ar?null:t,l.get(n,t)}catch(l){let c=zC(l);throw c===-200||c===-201?new E(c,null):l}finally{wt(s),Dn(a)}}resolveInjectorInitializers(){let n=N(null),t=Dn(this),i=wt(void 0),r;try{let o=this.get(io,gt,{self:!0});for(let a of o)a()}finally{Dn(t),wt(i),N(n)}}toString(){return"R3Injector[...]"}processProvider(n){n=mt(n);let t=lr(n)?n:mt(n&&n.provide),i=XC(n);if(!lr(n)&&n.multi===!0){let r=this.records.get(t);r||(r=Jr(void 0,Tl,!0),r.factory=()=>am(r.multi),this.records.set(t,r)),t=n,r.multi.push(n)}this.records.set(t,i)}hydrate(n,t,i){let r=N(null);try{if(t.value===yb)throw Sm("");return t.value===Tl&&(t.value=yb,t.value=t.factory(void 0,i)),typeof t.value=="object"&&t.value&&eE(t.value)&&this._ngOnDestroyHooks.add(t.value),t.value}finally{N(r)}}injectableDefInScope(n){if(!n.providedIn)return!1;let t=mt(n.providedIn);return typeof t=="string"?t==="any"||this.scopes.has(t):this.injectorDefTypes.has(t)}removeOnDestroy(n){let t=this._onDestroyHooks.indexOf(n);t!==-1&&this._onDestroyHooks.splice(t,1)}};function sm(e){let n=_a(e),t=n!==null?n.factory:xi(e);if(t!==null)return t;if(e instanceof _)throw new E(-204,!1);if(e instanceof Function)return QC(e);throw new E(-204,!1)}function QC(e){if(e.length>0)throw new E(-204,!1);let t=jC(e);return t!==null?()=>t.factory(e):()=>new e}function XC(e){if(Fb(e))return Jr(void 0,e.useValue);{let n=Tm(e);return Jr(n,Tl)}}function Tm(e,n,t){let i;if(lr(e)){let r=mt(e);return xi(r)||sm(r)}else if(Fb(e))i=()=>mt(e.useValue);else if(ZC(e))i=()=>e.useFactory(...am(e.deps||[]));else if(YC(e))i=(r,o)=>F(mt(e.useExisting),o!==void 0&&o&8?8:void 0);else{let r=mt(e&&(e.useClass||e.provide));if(JC(e))i=()=>new r(...am(e.deps));else return xi(r)||sm(r)}return i}function pa(e){if(e.destroyed)throw new E(-205,!1)}function Jr(e,n,t=!1){return{factory:e,value:n,multi:t?[]:void 0}}function JC(e){return!!e.deps}function eE(e){return e!==null&&typeof e=="object"&&typeof e.ngOnDestroy=="function"}function tE(e){return typeof e=="function"||typeof e=="object"&&e.ngMetadataName==="InjectionToken"}function lm(e,n){for(let t of e)Array.isArray(t)?lm(t,n):t&&_m(t)?lm(t.\u0275providers,n):n(t)}function it(e,n){let t;e instanceof cr?(pa(e),t=e):t=new om(e);let i,r=Dn(t),o=wt(void 0);try{return n()}finally{Dn(r),wt(o)}}function Lb(){return Mb()!==void 0||el()!=null}var gn=0,L=1,G=2,qe=3,tn=4,at=5,Ii=6,oo=7,We=8,Nn=9,bn=10,Re=11,ao=12,km=13,Mi=14,ft=15,Xn=16,ur=17,Tn=18,Ea=19,Am=20,Yn=21,$l=22,Zn=23,zt=24,mr=25,jb=26,so=27,Be=28,Vb=1,Rm=6,Ni=7,Da=8,fr=9,Ke=10;function Jn(e){return Array.isArray(e)&&typeof e[Vb]=="object"}function nn(e){return Array.isArray(e)&&e[Vb]===!0}function Om(e){return(e.flags&4)!==0}function ei(e){return e.componentOffset>-1}function lo(e){return(e.flags&1)===1}function ti(e){return!!e.template}function co(e){return(e[G]&512)!==0}function pr(e){return(e[G]&256)===256}var Me=(function(e){return e[e.NONE=0]="NONE",e[e.HTML=1]="HTML",e[e.STYLE=2]="STYLE",e[e.SCRIPT=3]="SCRIPT",e[e.URL=4]="URL",e[e.RESOURCE_URL=5]="RESOURCE_URL",e[e.ATTRIBUTE_NO_BINDING=6]="ATTRIBUTE_NO_BINDING",e})(Me||{}),ha,wi="svg",Gl="math",cm="",_b="*",dm=()=>Object.create(null);function nE(){return ha||(ha=dm(),_i(Me.HTML,void 0,[["iframe",["srcdoc"]],["*",["innerHTML","outerHTML"]]]),_i(Me.STYLE,void 0,[["*",["style"]]]),_i(Me.URL,void 0,[["*",["formAction"]],["area",["href"]],["a",["href","xlink:href"]],["form",["action"]]]),_i(Me.URL,Gl,[["*",["href","xlink:href"]]]),_i(Me.RESOURCE_URL,void 0,[["base",["href"]],["embed",["src"]],["frame",["src"]],["iframe",["src"]],["link",["href"]],["object",["codebase","data"]]]),_i(Me.URL,wi,[["a",["href","xlink:href"]]]),_i(Me.ATTRIBUTE_NO_BINDING,wi,[["animate",["attributeName","values","to","from"]],["set",["to","attributeName"]],["animateMotion",["attributeName"]],["animateTransform",["attributeName"]]]),_i(Me.ATTRIBUTE_NO_BINDING,void 0,[["unknown",["attributeName","values","to","from","sandbox","allow","allowFullscreen","referrerPolicy","csp","fetchPriority","credentialless"]],["iframe",["sandbox","allow","allowFullscreen","referrerPolicy","csp","fetchPriority","credentialless"]]]),ha)}function _i(e,n,t){let i=n??cm;for(let[r,o]of t){let a=r.toLowerCase();for(let s of o){let l=s.toLowerCase(),c=ha[l]??=dm(),d=c[i]??=dm();d[a]=e}}}function Bb(e,n,t){let i=nE(),r=n.replace(/^:+/,"").toLowerCase(),o=i[r];if(!o)return Me.NONE;let a=e.toLowerCase(),s;if(t){let l=o[t];l&&(s=l[a]??l[_b])}if(s===void 0){let l=o[cm];l&&(s=l[a]??l[_b])}if(s===void 0&&(!t||t===cm)){let l=o[wi];l&&(s=l[a])}return s??Me.NONE}function pt(e){for(;Array.isArray(e);)e=e[gn];return e}function Fm(e,n){return pt(n[e])}function Rt(e,n){return pt(n[e.index])}function ql(e,n){return e.data[n]}function Pm(e,n){return e[n]}function Lm(e,n,t,i){t>=e.data.length&&(e.data[t]=null,e.blueprint[t]=null),n[t]=i}function rn(e,n){let t=n[e];return Jn(t)?t:t[gn]}function zb(e){return(e[G]&4)===4}function Wl(e){return(e[G]&128)===128}function Ub(e){return nn(e[qe])}function Ut(e,n){return n==null?null:e[n]}function jm(e){e[ur]=0}function Vm(e){e[G]&1024||(e[G]|=1024,Wl(e)&&hr(e))}function Hb(e,n){for(;e>0;)n=n[Mi],e--;return n}function Ia(e){return!!(e[G]&5120||e[zt]?.dirty)}function Kl(e){e[bn].changeDetectionScheduler?.notify(8),e[G]&64&&(e[G]|=1024),Ia(e)&&hr(e)}function hr(e){e[bn].changeDetectionScheduler?.notify(0);let n=Qn(e);for(;n!==null&&!(n[G]&4096||(n[G]|=4096,!Wl(n)));)n=Qn(n)}function Yl(e,n){if(pr(e))throw new E(911,!1);e[Yn]===null&&(e[Yn]=[]),e[Yn].push(n)}function $b(e,n){if(e[Yn]===null)return;let t=e[Yn].indexOf(n);t!==-1&&e[Yn].splice(t,1)}function Qn(e){let n=e[qe];return nn(n)?n[qe]:n}function Bm(e){return e[oo]??=[]}function zm(e){return e.cleanup??=[]}function Gb(e,n,t,i){let r=Bm(n);r.push(t),e.firstCreatePass&&zm(e).push(i,r.length-1)}var ae={lFrame:iv(null),bindingsEnabled:!0,skipHydrationRootTNode:null};var um=!1;function qb(){return ae.lFrame.elementDepthCount}function Wb(){ae.lFrame.elementDepthCount++}function Um(){ae.lFrame.elementDepthCount--}function Zl(){return ae.bindingsEnabled}function Hm(){return ae.skipHydrationRootTNode!==null}function $m(e){return ae.skipHydrationRootTNode===e}function Gm(){ae.skipHydrationRootTNode=null}function B(){return ae.lFrame.lView}function Le(){return ae.lFrame.tView}function St(e){return ae.lFrame.contextLView=e,e[We]}function Ct(e){return ae.lFrame.contextLView=null,e}function st(){let e=qm();for(;e!==null&&e.type===64;)e=e.parent;return e}function qm(){return ae.lFrame.currentTNode}function Kb(){let e=ae.lFrame,n=e.currentTNode;return e.isParent?n:n.parent}function uo(e,n){let t=ae.lFrame;t.currentTNode=e,t.isParent=n}function Wm(){return ae.lFrame.isParent}function Km(){ae.lFrame.isParent=!1}function Yb(){return ae.lFrame.contextLView}function Ym(){return um}function ba(e){let n=um;return um=e,n}function Ma(){let e=ae.lFrame,n=e.bindingRootIndex;return n===-1&&(n=e.bindingRootIndex=e.tView.bindingStartIndex),n}function Zb(){return ae.lFrame.bindingIndex}function Qb(e){return ae.lFrame.bindingIndex=e}function gr(){return ae.lFrame.bindingIndex++}function Ql(e){let n=ae.lFrame,t=n.bindingIndex;return n.bindingIndex=n.bindingIndex+e,t}function Xb(){return ae.lFrame.inI18n}function Jb(e,n){let t=ae.lFrame;t.bindingIndex=t.bindingRootIndex=e,Xl(n)}function ev(){return ae.lFrame.currentDirectiveIndex}function Xl(e){ae.lFrame.currentDirectiveIndex=e}function tv(e){let n=ae.lFrame.currentDirectiveIndex;return n===-1?null:e[n]}function Jl(){return ae.lFrame.currentQueryIndex}function Na(e){ae.lFrame.currentQueryIndex=e}function iE(e){let n=e[L];return n.type===2?n.declTNode:n.type===1?e[at]:null}function Zm(e,n,t){if(t&4){let r=n,o=e;for(;r=r.parent,r===null&&!(t&1);)if(r=iE(o),r===null||(o=o[Mi],r.type&10))break;if(r===null)return!1;n=r,e=o}let i=ae.lFrame=nv();return i.currentTNode=n,i.lView=e,!0}function ec(e){let n=nv(),t=e[L];ae.lFrame=n,n.currentTNode=t.firstChild,n.lView=e,n.tView=t,n.contextLView=e,n.bindingIndex=t.bindingStartIndex,n.inI18n=!1}function nv(){let e=ae.lFrame,n=e===null?null:e.child;return n===null?iv(e):n}function iv(e){let n={currentTNode:null,isParent:!0,lView:null,tView:null,selectedIndex:-1,contextLView:null,elementDepthCount:0,currentNamespace:null,currentDirectiveIndex:-1,bindingRootIndex:-1,bindingIndex:-1,currentQueryIndex:0,parent:e,child:null,inI18n:!1};return e!==null&&(e.child=n),n}function rv(){let e=ae.lFrame;return ae.lFrame=e.parent,e.currentTNode=null,e.lView=null,e}var Qm=rv;function tc(){let e=rv();e.isParent=!0,e.tView=null,e.selectedIndex=-1,e.contextLView=null,e.elementDepthCount=0,e.currentDirectiveIndex=-1,e.currentNamespace=null,e.bindingRootIndex=-1,e.bindingIndex=-1,e.currentQueryIndex=0}function ov(e){return(ae.lFrame.contextLView=Hb(e,ae.lFrame.contextLView))[We]}function vn(){return ae.lFrame.selectedIndex}function Ti(e){ae.lFrame.selectedIndex=e}function mo(){let e=ae.lFrame;return ql(e.tView,e.selectedIndex)}function Ta(){ae.lFrame.currentNamespace=wi}function Xm(){return ae.lFrame.currentNamespace}var av=!0;function nc(){return av}function ka(e){av=e}function mm(e,n=null,t=null,i){let r=Jm(e,n,t,i);return r.resolveInjectorInitializers(),r}function Jm(e,n=null,t=null,i,r=new Set){let o=[t||gt,Rb(e)],a;return new cr(o,n||ro(),a||null,r)}var ke=class e{static THROW_IF_NOT_FOUND=ar;static NULL=new eo;static create(n,t){if(Array.isArray(n))return mm({name:""},t,n,"");{let i=n.name??"";return mm({name:i},n.parent,n.providers,i)}}static \u0275prov=oe({token:e,providedIn:"any",factory:()=>F(Dm)});static __NG_ELEMENT_ID__=-1},se=new _(""),Xe=class{static __NG_ELEMENT_ID__=rE;static __NG_ENV_ID__=n=>n},Rl=class extends Xe{_lView;constructor(n){super(),this._lView=n}get destroyed(){return pr(this._lView)}onDestroy(n){let t=this._lView;return Yl(t,n),()=>$b(t,n)}};function rE(){return new Rl(B())}var sv=!1,lv=new _(""),ni=(()=>{class e{taskId=0;pendingTasks=new Set;destroyed=!1;pendingTask=new nt(!1);debugTaskTracker=u(lv,{optional:!0});get hasPendingTasks(){return this.destroyed?!1:this.pendingTask.value}get hasPendingTasksObservable(){return this.destroyed?new Y(t=>{t.next(!1),t.complete()}):this.pendingTask}add(){!this.hasPendingTasks&&!this.destroyed&&this.pendingTask.next(!0);let t=this.taskId++;return this.pendingTasks.add(t),this.debugTaskTracker?.add(t),t}has(t){return this.pendingTasks.has(t)}remove(t){this.pendingTasks.delete(t),this.debugTaskTracker?.remove(t),this.pendingTasks.size===0&&this.hasPendingTasks&&this.pendingTask.next(!1)}ngOnDestroy(){this.pendingTasks.clear(),this.hasPendingTasks&&this.pendingTask.next(!1),this.destroyed=!0,this.pendingTask.unsubscribe()}static \u0275prov=oe({token:e,providedIn:"root",factory:()=>new e})}return e})(),fm=class extends k{__isAsync;destroyRef=void 0;pendingTasks=void 0;constructor(n=!1){super(),this.__isAsync=n,Lb()&&(this.destroyRef=u(Xe,{optional:!0})??void 0,this.pendingTasks=u(ni,{optional:!0})??void 0)}emit(n){let t=N(null);try{super.next(n)}finally{N(t)}}subscribe(n,t,i){let r=n,o=t||(()=>null),a=i;if(n&&typeof n=="object"){let l=n;r=l.next?.bind(l),o=l.error?.bind(l),a=l.complete?.bind(l)}this.__isAsync&&(o=this.wrapInTimeout(o),r&&(r=this.wrapInTimeout(r)),a&&(a=this.wrapInTimeout(a)));let s=super.subscribe({next:r,error:o,complete:a});return n instanceof pe&&n.add(s),s}wrapInTimeout(n){return t=>{let i=this.pendingTasks?.add();setTimeout(()=>{try{n(t)}finally{i!==void 0&&this.pendingTasks?.remove(i)}})}}},te=fm;function Ol(...e){}function ef(e){let n,t;function i(){e=Ol;try{t!==void 0&&typeof cancelAnimationFrame=="function"&&cancelAnimationFrame(t),n!==void 0&&clearTimeout(n)}catch(r){}}return n=setTimeout(()=>{e(),i()}),typeof requestAnimationFrame=="function"&&(t=requestAnimationFrame(()=>{e(),i()})),()=>i()}function cv(e){return queueMicrotask(()=>e()),()=>{e=Ol}}var dv="isAngularZone",q=class e{hasPendingMacrotasks=!1;hasPendingMicrotasks=!1;isStable=!0;onUnstable=new te(!1);onMicrotaskEmpty=new te(!1);onStable=new te(!1);onError=new te(!1);constructor(n){let{enableLongStackTrace:t=!1,shouldCoalesceEventChangeDetection:i=!1,shouldCoalesceRunChangeDetection:r=!1,scheduleInRootZone:o=sv}=n;if(typeof Zone>"u")throw new E(908,!1);Zone.assertZonePatched();let a=this;a._nesting=0,a._outer=a._inner=Zone.current,Zone.TaskTrackingZoneSpec&&(a._inner=a._inner.fork(new Zone.TaskTrackingZoneSpec)),t&&Zone.longStackTraceZoneSpec&&(a._inner=a._inner.fork(Zone.longStackTraceZoneSpec)),a.shouldCoalesceEventChangeDetection=!r&&i,a.shouldCoalesceRunChangeDetection=r,a.callbackScheduled=!1,a.scheduleInRootZone=o,sE(a)}static isInAngularZone(){return typeof Zone<"u"&&Zone.current.get(dv)===!0}static assertInAngularZone(){if(!e.isInAngularZone())throw new E(909,!1)}static assertNotInAngularZone(){if(e.isInAngularZone())throw new E(909,!1)}run(n,t,i){return this._inner.run(n,t,i)}runTask(n,t,i,r){let o=this._inner,a=o.scheduleEventTask("NgZoneEvent: "+r,n,oE,Ol,Ol);try{return o.runTask(a,t,i)}finally{o.cancelTask(a)}}runGuarded(n,t,i){return this._inner.runGuarded(n,t,i)}runOutsideAngular(n){return this._outer.run(n)}},oE={};function tf(e){if(e._nesting==0&&!e.hasPendingMicrotasks&&!e.isStable)try{e._nesting++,e.onMicrotaskEmpty.emit(null)}finally{if(e._nesting--,!e.hasPendingMicrotasks)try{e.runOutsideAngular(()=>e.onStable.emit(null))}finally{e.isStable=!0}}}function aE(e){if(e.isCheckStableRunning||e.callbackScheduled)return;e.callbackScheduled=!0;function n(){ef(()=>{e.callbackScheduled=!1,pm(e),e.isCheckStableRunning=!0,tf(e),e.isCheckStableRunning=!1})}e.scheduleInRootZone?Zone.root.run(()=>{n()}):e._outer.run(()=>{n()}),pm(e)}function sE(e){let n=()=>{aE(e)};e._inner=e._inner.fork({name:"angular",properties:{[dv]:!0},onInvokeTask:(t,i,r,o,a,s)=>{if(lE(s))return t.invokeTask(r,o,a,s);try{return xb(e),t.invokeTask(r,o,a,s)}finally{(e.shouldCoalesceEventChangeDetection&&o.type==="eventTask"||e.shouldCoalesceRunChangeDetection)&&n(),wb(e)}},onInvoke:(t,i,r,o,a,s,l)=>{try{return xb(e),t.invoke(r,o,a,s,l)}finally{e.shouldCoalesceRunChangeDetection&&!e.callbackScheduled&&!cE(s)&&n(),wb(e)}},onHasTask:(t,i,r,o)=>{t.hasTask(r,o),i===r&&(o.change=="microTask"?(e._hasPendingMicrotasks=o.microTask,pm(e),tf(e)):o.change=="macroTask"&&(e.hasPendingMacrotasks=o.macroTask))},onHandleError:(t,i,r,o)=>(t.handleError(r,o),e.runOutsideAngular(()=>e.onError.emit(o)),!1)})}function pm(e){e._hasPendingMicrotasks||(e.shouldCoalesceEventChangeDetection||e.shouldCoalesceRunChangeDetection)&&e.callbackScheduled===!0?e.hasPendingMicrotasks=!0:e.hasPendingMicrotasks=!1}function xb(e){e._nesting++,e.isStable&&(e.isStable=!1,e.onUnstable.emit(null))}function wb(e){e._nesting--,tf(e)}var va=class{hasPendingMicrotasks=!1;hasPendingMacrotasks=!1;isStable=!0;onUnstable=new te;onMicrotaskEmpty=new te;onStable=new te;onError=new te;run(n,t,i){return n.apply(t,i)}runGuarded(n,t,i){return n.apply(t,i)}runOutsideAngular(n){return n()}runTask(n,t,i,r){return n.apply(t,i)}};function lE(e){return uv(e,"__ignore_ng_zone__")}function cE(e){return uv(e,"__scheduler_tick__")}function uv(e,n){return!Array.isArray(e)||e.length!==1?!1:e[0]?.data?.[n]===!0}var bt=class{_console=console;handleError(n){this._console.error("ERROR",n)}};function mv(e){return fv(e)?e:new hm(e)}function fv(e){return e instanceof Error||typeof e=="object"&&e!==null&&typeof e.name=="string"&&typeof e.message=="string"}var hm=class extends Error{constructor(n){super(String(n),{cause:n}),this.name="ErrorBoundaryWrappedError"}},Ht=new _("",{factory:()=>{let e=u(q),n=u(Ge),t=!1,i;return r=>{e.runOutsideAngular(()=>{n.destroyed&&!i?t?console.error("ERROR",r):setTimeout(()=>{throw r}):(i??=n.get(bt),i.handleError(r))})}}}),pv={provide:io,useValue:()=>{let e=u(bt,{optional:!0})},multi:!0};function A(e,n){let[t,i,r]=ju(e,n?.equal),o=t,a=o[Ze];return o.set=i,o.update=r,o.asReadonly=ic.bind(o),o}function ic(){let e=this[Ze];if(e.readonlyFn===void 0){let n=()=>this();n[Ze]=e,e.readonlyFn=n}return e.readonlyFn}var br=new _("",{factory:()=>dE}),dE="ng";var rc=new _(""),vr=new _("",{providedIn:"platform",factory:()=>"unknown"}),nf=new _(""),ki=new _("",{factory:()=>u(se).body?.querySelector("[ngCspNonce]")?.getAttribute("ngCspNonce")||null});var Aa=(()=>{class e{view;node;constructor(t,i){this.view=t,this.node=i}static __NG_ELEMENT_ID__=uE}return e})();function uE(){return new Aa(B(),st())}var Mn=class{},Ra=new _("",{factory:()=>!0});var rf=new _(""),oc=(()=>{class e{static \u0275prov=oe({token:e,providedIn:"root",factory:()=>new gm})}return e})(),gm=class{dirtyEffectCount=0;queues=new Map;add(n){this.enqueue(n),this.schedule(n)}schedule(n){n.dirty&&this.dirtyEffectCount++}remove(n){let t=n.zone,i=this.queues.get(t);i.has(n)&&(i.delete(n),n.dirty&&this.dirtyEffectCount--)}enqueue(n){let t=n.zone;this.queues.has(t)||this.queues.set(t,new Set);let i=this.queues.get(t);i.has(n)||i.add(n)}flush(){for(;this.dirtyEffectCount>0;){let n=!1;for(let[t,i]of this.queues)t===null?n||=this.flushQueue(i):n||=t.run(()=>this.flushQueue(i));n||(this.dirtyEffectCount=0)}}flushQueue(n){let t=!1;for(let i of n)i.dirty&&(this.dirtyEffectCount--,t=!0,i.run());return t}},Fl=class{constructor(n){this[Ze]=n}destroy(){this[Ze].destroy()}};function on(e,n){let t=n?.injector??u(ke),i=n?.manualCleanup!==!0?t.get(Xe):null,r,o=t.get(Aa,null,{optional:!0}),a=t.get(Mn);return o!==null?(r=gv(o.view,a,e),i instanceof Rl&&i._lView===o.view&&(i=null)):r=pE(e,t.get(oc),a),r.injector=t,i!==null&&(r.onDestroyFns=[i.onDestroy(()=>r.destroy())]),new Fl(r)}var hv=$(v({},Vu),{cleanupFns:void 0,zone:null,onDestroyFns:null,run(){let e=ba(!1);try{Bu(this)}finally{ba(e)}},cleanup(){if(!this.cleanupFns?.length)return;let e=N(null);try{for(;this.cleanupFns.length;)this.cleanupFns.pop()()}finally{this.cleanupFns=[],N(e)}}}),mE=$(v({},hv),{consumerMarkedDirty(){this.scheduler.schedule(this),this.notifier.notify(12)},destroy(){if(gi(this),this.onDestroyFns!==null)for(let e of this.onDestroyFns)e();this.cleanup(),this.scheduler.remove(this)}}),fE=$(v({},hv),{consumerMarkedDirty(){this.view[G]|=4096,hr(this.view),this.notifier.notify(13)},destroy(){if(gi(this),this.onDestroyFns!==null)for(let e of this.onDestroyFns)e();this.cleanup(),this.view[Zn]?.delete(this)}});function gv(e,n,t){let i=Object.create(fE);return i.view=e,i.zone=typeof Zone<"u"?Zone.current:null,i.notifier=n,i.userFn=t,i.fn=bv(i,t),e[Zn]??=new Set,e[Zn].add(i),i.consumerMarkedDirty(i),i}function pE(e,n,t){let i=Object.create(mE);return i.userFn=e,i.fn=bv(i,e),i.scheduler=n,i.notifier=t,i.zone=typeof Zone<"u"?Zone.current:null,i.scheduler.add(i),i.notifier.notify(12),i}function bv(e,n){return()=>{n(t=>(e.cleanupFns??=[]).push(t))}}function $t(e){return typeof e=="function"&&e[Ze]!==void 0}var Oa=(()=>{class e{internalPendingTasks=u(ni);scheduler=u(Mn);errorHandler=u(Ht);destroyRef=u(Xe);add(){let t=this.internalPendingTasks.add();return()=>{this.internalPendingTasks.has(t)&&(this.scheduler.notify(11),this.internalPendingTasks.remove(t))}}run(t){let i=this.add();try{t().catch(r=>{this.destroyRef.destroyed||this.errorHandler(r)}).finally(i)}catch(r){this.destroyRef.destroyed||this.errorHandler(r),i()}}static \u0275prov=oe({token:e,providedIn:"root",factory:()=>new e})}return e})();var Rc=Symbol("InputSignalNode#UNSET"),ry=$(v({},$r),{transformFn:void 0,applyValueToInputSignal(e,n){bi(e,n)}});function Ha(e){return{toString:e}.toString()}var ye=(function(e){return e[e.TemplateCreateStart=0]="TemplateCreateStart",e[e.TemplateCreateEnd=1]="TemplateCreateEnd",e[e.TemplateUpdateStart=2]="TemplateUpdateStart",e[e.TemplateUpdateEnd=3]="TemplateUpdateEnd",e[e.LifecycleHookStart=4]="LifecycleHookStart",e[e.LifecycleHookEnd=5]="LifecycleHookEnd",e[e.OutputStart=6]="OutputStart",e[e.OutputEnd=7]="OutputEnd",e[e.BootstrapApplicationStart=8]="BootstrapApplicationStart",e[e.BootstrapApplicationEnd=9]="BootstrapApplicationEnd",e[e.BootstrapComponentStart=10]="BootstrapComponentStart",e[e.BootstrapComponentEnd=11]="BootstrapComponentEnd",e[e.ChangeDetectionStart=12]="ChangeDetectionStart",e[e.ChangeDetectionEnd=13]="ChangeDetectionEnd",e[e.ChangeDetectionSyncStart=14]="ChangeDetectionSyncStart",e[e.ChangeDetectionSyncEnd=15]="ChangeDetectionSyncEnd",e[e.AfterRenderHooksStart=16]="AfterRenderHooksStart",e[e.AfterRenderHooksEnd=17]="AfterRenderHooksEnd",e[e.ComponentStart=18]="ComponentStart",e[e.ComponentEnd=19]="ComponentEnd",e[e.DeferBlockStateStart=20]="DeferBlockStateStart",e[e.DeferBlockStateEnd=21]="DeferBlockStateEnd",e[e.DynamicComponentStart=22]="DynamicComponentStart",e[e.DynamicComponentEnd=23]="DynamicComponentEnd",e[e.HostBindingsUpdateStart=24]="HostBindingsUpdateStart",e[e.HostBindingsUpdateEnd=25]="HostBindingsUpdateEnd",e})(ye||{}),pc=class{previousValue;currentValue;firstChange;constructor(n,t,i){this.previousValue=n,this.currentValue=t,this.firstChange=i}isFirstChange(){return this.firstChange}};function oy(e,n,t,i){n!==null?n.applyValueToInputSignal(n,i):e[t]=i}var ay=null,Je=(()=>{ay=vv;let e=()=>vv;return e.ngInherit=!0,e})();function CE(){return ay}function vv(e){return e.type.prototype.ngOnChanges&&(e.setInput=DE),EE}function EE(){let e=sy(this),n=e?.current;if(n){let t=e.previous;if(t===Ei)e.previous=n;else for(let i in n)t[i]=n[i];e.current=null,this.ngOnChanges(n)}}function DE(e,n,t,i,r){let o=this.declaredInputs[i],a=sy(e)||IE(e,{previous:Ei,current:null}),s=a.current||(a.current={}),l=a.previous,c=l[o];s[o]=new pc(c&&c.currentValue,t,l===Ei),oy(e,n,r,t)}var gf="__ngSimpleChanges__";function sy(e){return Object.hasOwn(e,gf)&&e[gf]||null}function IE(e,n){return e[gf]=n}var yv=[];var Te=function(e,n=null,t){for(let i=0;i<yv.length;i++){let r=yv[i];r(e,n,t)}};function ME(e,n,t){let{ngOnChanges:i,ngOnInit:r,ngDoCheck:o}=n.type.prototype;if(i){let a=CE()(n);(t.preOrderHooks??=[]).push(e,a),(t.preOrderCheckHooks??=[]).push(e,a)}r&&(t.preOrderHooks??=[]).push(0-e,r),o&&((t.preOrderHooks??=[]).push(e,o),(t.preOrderCheckHooks??=[]).push(e,o))}function ly(e,n){for(let t=n.directiveStart,i=n.directiveEnd;t<i;t++){let o=e.data[t].type.prototype,{ngAfterContentInit:a,ngAfterContentChecked:s,ngAfterViewInit:l,ngAfterViewChecked:c,ngOnDestroy:d}=o;a&&(e.contentHooks??=[]).push(-t,a),s&&((e.contentHooks??=[]).push(t,s),(e.contentCheckHooks??=[]).push(t,s)),l&&(e.viewHooks??=[]).push(-t,l),c&&((e.viewHooks??=[]).push(t,c),(e.viewCheckHooks??=[]).push(t,c)),d!=null&&(e.destroyHooks??=[]).push(t,d)}}function dc(e,n,t){cy(e,n,3,t)}function uc(e,n,t,i){(e[G]&3)===t&&cy(e,n,t,i)}function of(e,n){let t=e[G];(t&3)===n&&(t&=8191,t+=1,e[G]=t)}function cy(e,n,t,i){let r=i!==void 0?e[ur]&65535:0,o=i??-1,a=n.length-1,s=0;for(let l=r;l<a;l++)if(typeof n[l+1]=="number"){if(s=n[l],i!=null&&s>=i)break}else n[l]<0&&(e[ur]+=65536),(s<o||o==-1)&&(NE(e,t,n,l),e[ur]=(e[ur]&4294901760)+l+2),l++}function _v(e,n){Te(ye.LifecycleHookStart,e,n);let t=N(null);try{n.call(e)}finally{N(t),Te(ye.LifecycleHookEnd,e,n)}}function NE(e,n,t,i){let r=t[i]<0,o=t[i+1],a=r?-t[i]:t[i],s=e[a];r?e[G]>>13<e[ur]>>16&&(e[G]&3)===n&&(e[G]+=8192,_v(s,o)):_v(s,o)}var ho=-1,_r=class{factory;name;injectImpl;resolving=!1;canSeeViewProviders;multi;componentProviders;index;providerFactory;constructor(n,t,i,r){this.factory=n,this.name=r,this.canSeeViewProviders=t,this.injectImpl=i}};function TE(e){return(e.flags&8)!==0}function kE(e){return(e.flags&16)!==0}function AE(e,n,t){let i=0;for(;i<t.length;){let r=t[i];if(typeof r=="number"){if(r!==0)break;i++;let o=t[i++],a=t[i++],s=t[i++];e.setAttribute(n,a,s,o)}else{let o=r,a=t[++i];RE(o)?e.setProperty(n,o,a):e.setAttribute(n,o,a),i++}}return i}function dy(e){return e===3||e===4||e===6}function RE(e){return e.charCodeAt(0)===64}function go(e,n){if(!(n===null||n.length===0))if(e===null||e.length===0)e=n.slice();else{let t=-1;for(let i=0;i<n.length;i++){let r=n[i];typeof r=="number"?t=r:t===0||(t===-1||t===2?xv(e,t,r,null,n[++i]):xv(e,t,r,null,null))}}return e}function xv(e,n,t,i,r){let o=0,a=e.length;if(n===-1)a=-1;else for(;o<e.length;){let s=e[o++];if(typeof s=="number"){if(s===n){a=-1;break}else if(s>n){a=o-1;break}}}for(;o<e.length;){let s=e[o];if(typeof s=="number")break;if(s===t){r!==null&&(e[o+1]=r);return}o++,r!==null&&o++}a!==-1&&(e.splice(a,0,n),o=a+1),e.splice(o++,0,t),r!==null&&e.splice(o++,0,r)}function uy(e){return e!==ho}function hc(e){return e&1048575}function OE(e){return e>>20}function gc(e,n){let t=OE(e),i=n;for(;t>0;)i=i[Mi],t--;return i}var bf=!0;function bc(e){let n=bf;return bf=e,n}var FE=256,my=FE-1,fy=5,PE=0,kn={};function LE(e,n,t){let i;typeof t=="string"?i=t.charCodeAt(0)||0:Object.hasOwn(t,dr)&&(i=t[dr]),i==null&&(i=t[dr]=PE++);let r=i&my,o=1<<r;n.data[e+(r>>fy)]|=o}function vc(e,n){let t=py(e,n);if(t!==-1)return t;let i=n[L];i.firstCreatePass&&(e.injectorIndex=n.length,af(i.data,e),af(n,null),af(i.blueprint,null));let r=Xf(e,n),o=e.injectorIndex;if(uy(r)){let a=hc(r),s=gc(r,n),l=s[L].data;for(let c=0;c<8;c++)n[o+c]=s[a+c]|l[a+c]}return n[o+8]=r,o}function af(e,n){e.push(0,0,0,0,0,0,0,0,n)}function py(e,n){return e.injectorIndex===-1||e.parent&&e.parent.injectorIndex===e.injectorIndex||n[e.injectorIndex+8]===null?-1:e.injectorIndex}function Xf(e,n){if(e.parent&&e.parent.injectorIndex!==-1)return e.parent.injectorIndex;let t=0,i=null,r=n;for(;r!==null;){if(i=yy(r),i===null)return ho;if(t++,r=r[Mi],i.injectorIndex!==-1)return i.injectorIndex|t<<20}return ho}function vf(e,n,t){LE(e,n,t)}function jE(e,n){if(n==="class")return e.classes;if(n==="style")return e.styles;let t=e.attrs;if(t){let i=t.length,r=0;for(;r<i;){let o=t[r];if(dy(o))break;if(o===0)r=r+2;else if(typeof o=="number")for(r++;r<i&&typeof t[r]=="string";)r++;else{if(o===n)return t[r+1];r=r+2}}}return null}function hy(e,n,t){if(t&8||e!==void 0)return e;Bl(n,"NodeInjector")}function gy(e,n,t,i){if(t&8&&i===void 0&&(i=null),(t&3)===0){let r=e[Nn],o=wt(void 0);try{return r?r.get(n,i,t&8):Cm(n,i,t&8)}finally{wt(o)}}return hy(i,n,t)}function by(e,n,t,i=0,r){if(e!==null){if(n[G]&2048&&!(i&2)){let a=UE(e,n,t,i,kn);if(a!==kn)return a}let o=vy(e,n,t,i,kn);if(o!==kn)return o}return gy(n,t,i,r)}function vy(e,n,t,i,r){let o=BE(t);if(typeof o=="function"){if(!Zm(n,e,i))return i&1?hy(r,t,i):gy(n,t,i,r);try{let a;if(a=o(i),a==null&&!(i&8))Bl(t);else return a}finally{Qm()}}else if(typeof o=="number"){let a=null,s=py(e,n),l=ho,c=i&1?n[ft][at]:null;for((s===-1||i&4)&&(l=s===-1?Xf(e,n):n[s+8],l===ho||!Sv(i,!1)?s=-1:(a=n[L],s=hc(l),n=gc(l,n)));s!==-1;){let d=n[L];if(wv(o,s,d.data)){let m=VE(s,n,t,a,i,c);if(m!==kn)return m}l=n[s+8],l!==ho&&Sv(i,n[L].data[s+8]===c)&&wv(o,s,n)?(a=d,s=hc(l),n=gc(l,n)):s=-1}}return r}function VE(e,n,t,i,r,o){let a=n[L],s=a.data[e+8],l=i==null?ei(s)&&bf:i!=a&&(s.type&3)!==0,c=r&1&&o===s,d=mc(s,a,t,l,c);return d!==null?ja(n,a,d,s,r):kn}function mc(e,n,t,i,r){let o=e.providerIndexes,a=n.data,s=o&1048575,l=e.directiveStart,c=e.directiveEnd,d=o>>20,m=i?s:s+d,p=r?s+d:c;for(let f=m;f<p;f++){let h=a[f];if(f<l&&t===h||f>=l&&h.type===t)return f}if(r){let f=a[l];if(f&&ti(f)&&f.type===t)return l}return null}function ja(e,n,t,i,r){let o=e[t],a=n.data;if(o instanceof _r){let s=o;if(s.resolving)throw Sm("");let l=bc(s.canSeeViewProviders);s.resolving=!0;let c=a[t].type||a[t],d,m=s.injectImpl?wt(s.injectImpl):null,p=Zm(e,i,0),f=N(null);try{o=e[t]=s.factory(void 0,r,a,e,i),n.firstCreatePass&&t>=i.directiveStart&&ME(t,a[t],n)}finally{N(f),m!==null&&wt(m),bc(l),s.resolving=!1,Qm()}}return o}function BE(e){if(typeof e=="string")return e.charCodeAt(0)||0;let n=Object.hasOwn(e,dr)?e[dr]:void 0;return typeof n=="number"?n>=0?n&my:zE:n}function wv(e,n,t){let i=1<<e;return!!(t[n+(e>>fy)]&i)}function Sv(e,n){return!(e&2)&&!(e&1&&n)}var ii=class{_tNode;_lView;constructor(n,t){this._tNode=n,this._lView=t}get(n,t,i){return by(this._tNode,this._lView,n,sr(i),t)}};function zE(){return new ii(st(),B())}function et(e){return Ha(()=>{let n=e.prototype.constructor,t=n[ga]||yf(n),i=Object.prototype,r=Object.getPrototypeOf(e.prototype).constructor;for(;r&&r!==i;){let o=r[ga]||yf(r);if(o&&o!==t)return o;r=Object.getPrototypeOf(r)}return o=>new o})}function yf(e){return vm(e)?()=>{let n=yf(mt(e));return n&&n()}:xi(e)}function UE(e,n,t,i,r){let o=e,a=n,s=i&1?n[ft][at]:null;for(;o!==null&&a!==null&&a[G]&2048&&!co(a);){let l=vy(o,a,t,i|2,kn);if(l!==kn)return l;if(i&=-5,i&1&&o===s)return r;let c=o.parent;if(!c){let d=a[Am];if(d){let m=d.get(t,kn,i);if(m!==kn)return m}c=yy(a),a=a[Mi]}o=c}return r}function yy(e){let n=e[L],t=n.type;return t===2?n.declTNode:t===1?e[at]:null}function $a(e){return jE(st(),e)}function T(e){return{token:e.token,providedIn:e.autoProvided===!1?null:"root",factory:e.factory,value:void 0}}function HE(){return wo(st(),B())}function wo(e,n){return new W(Rt(e,n))}var W=(()=>{class e{nativeElement;constructor(t){this.nativeElement=t}static __NG_ELEMENT_ID__=HE}return e})();function _y(e){return e instanceof W?e.nativeElement:e}function $E(){return this._results[Symbol.iterator]()}var Ot=class{_emitDistinctChangesOnly;dirty=!0;_onDirty=void 0;_results=[];_changesDetected=!1;_changes=void 0;length=0;first=void 0;last=void 0;get changes(){return this._changes??=new k}constructor(n=!1){this._emitDistinctChangesOnly=n}get(n){return this._results[n]}map(n){return this._results.map(n)}filter(n){return this._results.filter(n)}find(n){return this._results.find(n)}reduce(n,t){return this._results.reduce(n,t)}forEach(n){this._results.forEach(n)}some(n){return this._results.some(n)}toArray(){return this._results.slice()}toString(){return this._results.toString()}reset(n,t){this.dirty=!1;let i=Tb(n);(this._changesDetected=!Nb(this._results,i,t))&&(this._results=i,this.length=i.length,this.last=i[this.length-1],this.first=i[0])}notifyOnChanges(){this._changes!==void 0&&(this._changesDetected||!this._emitDistinctChangesOnly)&&this._changes.next(this)}onDirty(n){this._onDirty=n}setDirty(){this.dirty=!0,this._onDirty?.()}destroy(){this._changes!==void 0&&(this._changes.complete(),this._changes.unsubscribe())}[Symbol.iterator]=$E},GE=/(^-?|--!?)>|<(?=!--|!-$)/g,qE=/(<|>)/g,WE="\u200B$1\u200B";function KE(e){return e.replace(GE,n=>n.replace(qE,WE))}function xy(e){let n=e.nextSibling;if(n&&e!==n.previousSibling)throw wy(n);return n}function YE(e){let n=e.firstChild;if(n&&(n.parentNode!==e||n.previousSibling!==null))throw wy(n);return n}function Cv(e){let n=e.nodeName;return typeof n=="string"?n:"FORM"}function wy(e){return new Error(`Action failed because the element is clobbered: ${e.outerHTML}`)}function Sy(e){return(e.flags&128)===128}var Jf=(function(e){return e[e.OnPush=0]="OnPush",e[e.Eager=1]="Eager",e[e.Default=1]="Default",e})(Jf||{}),Cy=new Map,ZE=0;function QE(){return ZE++}function XE(e){Cy.set(e[Ea],e)}function _f(e){Cy.delete(e[Ea])}var Ev="__ngContext__";function bo(e,n){Jn(n)?(e[Ev]=n[Ea],XE(n)):e[Ev]=n}function Ey(e){return Iy(e[ao])}function Dy(e){return Iy(e[tn])}function Iy(e){for(;e!==null&&!nn(e);)e=e[tn];return e}var xf;function ep(e){xf=e}function My(){if(xf!==void 0)return xf;if(typeof document<"u")return document;throw new E(210,!1)}var Ny="r";var Ty="di";var ky=!1,Ay=new _("",{factory:()=>ky});var Dv=new WeakMap;function JE(e,n){if(e==null||typeof e!="object")return;let t=Dv.get(e);t||(t=new WeakSet,Dv.set(e,t)),t.add(n)}var eD=(e,n,t,i)=>{};function tD(e,n,t,i){eD(e,n,t,i)}function Oc(e){return(e.flags&32)===32}var nD=()=>null;function wf(e,n,t=!1){return nD(e,n,t)}function Ry(e,n){let t=e.contentQueries;if(t!==null){let i=N(null);try{for(let r=0;r<t.length;r+=2){let o=t[r],a=t[r+1];if(a!==-1){let s=e.data[a];Na(o),s.contentQueries(2,n[a],a)}}}finally{N(i)}}}function Sf(e,n,t){Na(0);let i=N(null);try{n(e,t)}finally{N(i)}}function tp(e,n,t){if(Om(n)){let i=N(null);try{let r=n.directiveStart,o=n.directiveEnd;for(let a=r;a<o;a++){let s=e.data[a];if(s.contentQueries){let l=t[a];s.contentQueries(1,l,a)}}}finally{N(i)}}}var xn=(function(e){return e[e.Emulated=0]="Emulated",e[e.None=2]="None",e[e.ShadowDom=3]="ShadowDom",e[e.ExperimentalIsolatedShadowDom=4]="ExperimentalIsolatedShadowDom",e})(xn||{}),ri=class{changingThisBreaksApplicationSecurity;constructor(n){this.changingThisBreaksApplicationSecurity=n}toString(){return`SafeValue must use [property]=binding: ${this.changingThisBreaksApplicationSecurity}`}},Cf=class extends ri{getTypeName(){return"HTML"}},Ef=class extends ri{getTypeName(){return"Style"}},Df=class extends ri{getTypeName(){return"Script"}},If=class extends ri{getTypeName(){return"URL"}},Mf=class extends ri{getTypeName(){return"ResourceURL"}};function Gt(e){return e instanceof ri?e.changingThisBreaksApplicationSecurity:e}function oi(e,n){let t=Oy(e);if(t!=null&&t!==n){if(t==="ResourceURL"&&n==="URL")return!0;throw new Error(`Required a safe ${n}, got a ${t} (see ${bm})`)}return t===n}function Oy(e){return e instanceof ri&&e.getTypeName()||null}function np(e){return new Cf(e)}function ip(e){return new Ef(e)}function rp(e){return new Df(e)}function op(e){return new If(e)}function ap(e){return new Mf(e)}var Fy={"http://www.w3.org/2000/svg":wi,"http://www.w3.org/1998/Math/MathML":Gl},ac;function iD(){if(ac===void 0&&(ac=null,Ci.trustedTypes))try{ac=Ci.trustedTypes.createPolicy("angular",{createHTML:e=>e,createScript:e=>e,createScriptURL:e=>e})}catch(e){}return ac}function Fc(e){return iD()?.createHTML(e)||e}var sc;function rD(){if(sc===void 0&&(sc=null,Ci.trustedTypes))try{sc=Ci.trustedTypes.createPolicy("angular#unsafe-bypass",{createHTML:e=>e,createScript:e=>e,createScriptURL:e=>e})}catch(e){}return sc}function sf(e){return rD()?.createScriptURL(e)||e}function oD(e){let n=new Tf(e);return aD()?new Nf(n):n}var Nf=class{inertDocumentHelper;constructor(n){this.inertDocumentHelper=n}getInertBodyElement(n){n="<body><remove></remove>"+n;try{let t=new window.DOMParser().parseFromString(Fc(n),"text/html").body;return t===null?this.inertDocumentHelper.getInertBodyElement(n):(t.firstChild?.remove(),t)}catch(t){return null}}},Tf=class{inertDocument;constructor(n){this.inertDocument=n.implementation.createHTMLDocument("sanitization-inert")}getInertBodyElement(n){let t=this.inertDocument.createElement("template");return t.innerHTML=Fc(n),t}};function aD(){try{return!!new window.DOMParser().parseFromString(Fc(""),"text/html")}catch(e){return!1}}var sD=/^(?!javascript:)(?:[a-z0-9+.-]+:|[^&:\/?#]*(?:[\/?#]|$))/i;function Ga(e){return e=String(e),e.match(sD)?e:"unsafe:"+e}function ai(e){let n=Object.create(null);for(let t of e.split(","))n[t]=!0;return n}function qa(...e){let n=Object.create(null);for(let t of e)for(let i in t)Object.hasOwn(t,i)&&(n[i]=!0);return n}var Py=ai("area,br,col,hr,img,wbr"),Ly=ai("colgroup,dd,dt,li,p,tbody,td,tfoot,th,thead,tr"),jy=ai("rp,rt"),lD=qa(jy,Ly),cD=qa(Ly,ai("address,article,aside,blockquote,caption,center,del,details,dialog,dir,div,dl,figure,figcaption,footer,h1,h2,h3,h4,h5,h6,header,hgroup,hr,ins,main,map,menu,nav,ol,pre,section,summary,table,ul")),dD=qa(jy,ai("a,abbr,acronym,audio,b,bdi,bdo,big,br,cite,code,del,dfn,em,font,i,img,ins,kbd,label,map,mark,picture,q,ruby,rp,rt,s,samp,small,source,span,strike,strong,sub,sup,time,track,tt,u,var,video")),Iv=qa(Py,cD,dD,lD),Vy=ai("background,cite,href,itemtype,longdesc,poster,src,xlink:href"),uD=ai("abbr,accesskey,align,alt,autoplay,axis,bgcolor,border,cellpadding,cellspacing,class,clear,color,cols,colspan,compact,controls,coords,datetime,default,dir,download,face,headers,height,hidden,hreflang,hspace,ismap,itemscope,itemprop,kind,label,lang,language,loop,media,muted,nohref,nowrap,open,preload,rel,rev,role,rows,rowspan,rules,scope,scrolling,shape,size,sizes,span,srclang,srcset,start,summary,tabindex,target,title,translate,type,usemap,valign,value,vspace,width"),mD=ai("aria-activedescendant,aria-atomic,aria-autocomplete,aria-busy,aria-checked,aria-colcount,aria-colindex,aria-colspan,aria-controls,aria-current,aria-describedby,aria-details,aria-disabled,aria-dropeffect,aria-errormessage,aria-expanded,aria-flowto,aria-grabbed,aria-haspopup,aria-hidden,aria-invalid,aria-keyshortcuts,aria-label,aria-labelledby,aria-level,aria-live,aria-modal,aria-multiline,aria-multiselectable,aria-orientation,aria-owns,aria-placeholder,aria-posinset,aria-pressed,aria-readonly,aria-relevant,aria-required,aria-roledescription,aria-rowcount,aria-rowindex,aria-rowspan,aria-selected,aria-setsize,aria-sort,aria-valuemax,aria-valuemin,aria-valuenow,aria-valuetext"),fD=qa(Vy,uD,mD),pD=ai("script,style,template"),hD=/^_(?:blank|self|parent|top)$/i,Mv=/(?:^|[\t\n\f\r ])opener(?:$|[\t\n\f\r ])/i,gD=/(?:^|[\t\n\f\r ])no(?:opener|referrer)(?:$|[\t\n\f\r ])/i,bD=/[\t\n\f\r ]+/,kf=class{sanitizedSomething=!1;buf=[];sanitizeChildren(n){let t=n.firstChild,i=!0,r=[];for(;t;){if(t.nodeType===Node.ELEMENT_NODE?i=this.startElement(t):t.nodeType===Node.TEXT_NODE?this.chars(t.nodeValue):this.sanitizedSomething=!0,i&&t.firstChild){r.push(t),t=YE(t);continue}for(;t;){t.nodeType===Node.ELEMENT_NODE&&this.endElement(t);let o=xy(t);if(o){t=o;break}t=r.pop()}}return this.buf.join("")}startElement(n){let t=Cv(n).toLowerCase();if(!Object.hasOwn(Iv,t))return this.sanitizedSomething=!0,!Object.hasOwn(pD,t);this.buf.push("<"),this.buf.push(t);let i=!1;if(t==="a"||t==="area"){let o=n.getAttribute("target");o&&!hD.test(o)&&(i=!0)}let r=n.attributes;for(let o=0;o<r.length;o++){let a=r.item(o),s=a.name,l=s.toLowerCase();if(!Object.hasOwn(fD,l)){this.sanitizedSomething=!0;continue}let c=a.value;if(Vy[l]&&(c=Ga(c)),l==="rel"){let d=this.sanitizeRel(c,i);if(i=!1,d===null)continue;c=d}this.buf.push(" ",s,'="',Nv(c),'"')}return i&&this.buf.push(' rel="noopener"'),this.buf.push(">"),!0}sanitizeRel(n,t){let i=Mv.test(n),r=t&&!gD.test(n);if(!i&&!r)return n;i&&(this.sanitizedSomething=!0);let o=n.split(bD).filter(a=>a&&!Mv.test(a));return r&&o.push("noopener"),o.length===0?null:o.join(" ")}endElement(n){let t=Cv(n).toLowerCase();Object.hasOwn(Iv,t)&&!Object.hasOwn(Py,t)&&(this.buf.push("</"),this.buf.push(t),this.buf.push(">"))}chars(n){this.buf.push(Nv(n))}},vD=/[\uD800-\uDBFF][\uDC00-\uDFFF]/g,yD=/([^\#-~ |!])/g;function Nv(e){return e.replace(/&/g,"&amp;").replace(vD,function(n){let t=n.charCodeAt(0),i=n.charCodeAt(1);return"&#"+((t-55296)*1024+(i-56320)+65536)+";"}).replace(yD,function(n){return"&#"+n.charCodeAt(0)+";"}).replace(/</g,"&lt;").replace(/>/g,"&gt;")}var lc;function sp(e,n){let t=null;try{lc=lc||oD(e);let i=n?String(n):"";t=lc.getInertBodyElement(i);let r=5,o=i;do{if(r===0)throw new Error("Failed to sanitize html because the input is unstable");r--,i=o,o=t.innerHTML,Tv(t),t=null,t=lc.getInertBodyElement(i)}while(i!==o);let s=new kf().sanitizeChildren(By(t)||t);return Fc(s)}finally{t&&Tv(t)}}function Tv(e){let n=By(e)||e;for(;n.firstChild;)n.firstChild.remove()}function By(e){return"content"in e&&_D(e)?e.content:null}function _D(e){return e.nodeType===Node.ELEMENT_NODE&&e.nodeName==="TEMPLATE"}function xD(e,n){return e.createText(n)}function wD(e,n,t){e.setValue(n,t)}function SD(e,n){return e.createComment(KE(n))}function zy(e,n,t){return e.createElement(n,t)}function yr(e,n,t,i,r){e.insertBefore(n,t,i,r)}function Uy(e,n,t){e.appendChild(n,t)}function kv(e,n,t,i,r){i!==null?yr(e,n,t,i,r):Uy(e,n,t)}function Hy(e,n,t,i){e.removeChild(null,n,t,i)}function CD(e,n,t,i,r,o,a){if(o==null)a?.(o,i||"",r),e.removeAttribute(n,r,t);else{let s=a==null?to(o):a(o,i||"",r);e.setAttribute(n,r,s,t)}}function ED(e,n,t){e.setAttribute(n,"style",t)}function DD(e,n,t){t===""?e.removeAttribute(n,"class"):e.setAttribute(n,"class",t)}function $y(e,n,t){let{mergedAttrs:i,classes:r,styles:o}=t;i!==null&&AE(e,n,i),r!==null&&DD(e,n,r),o!==null&&ED(e,n,o)}function ID(e,n=!0){if(e[0]!=":")return[null,e];let t=e.indexOf(":",1);if(t===-1||t===1){if(n)throw new Error(`Unsupported format "${e}" expecting ":namespace:name"`);return[null,e]}return[e.slice(1,t),e.slice(t+1)]}function Gy(e){let n=Wy();return n?n.sanitize(Me.URL,e)||"":oi(e,"URL")?Gt(e):Ga(to(e))}function qy(e){let n=Wy();if(n)return sf(n.sanitize(Me.RESOURCE_URL,e)||"");if(e==null)return sf("");if(oi(e,"ResourceURL"))return sf(Gt(e));throw new E(-904,!1)}function MD(e,n){switch(ND(e,n)){case Me.RESOURCE_URL:return qy;case Me.URL:return Gy;default:return null}}function lp(e,n,t){return MD(n,t)?.(e)??e}function Wy(){let e=B();return e&&e[bn].sanitizer}function ND(e,n){let[t,i]=TD(e);return Bb(i,n,t)}function TD(e){e=e.toLowerCase();let n=ID(e,!1);if(n[0])return n;let i=vn()===-1?null:mo(),r=i?.namespace;if(e==="#host"&&i?.type===2){let o=Rt(i,B());if(o.tagName&&(e=o.tagName.toLowerCase()),r==null){let a=o.namespaceURI;r=a&&Fy[a]}}return[r,e]}function kD(e){return e instanceof Function?e():e}function AD(e,n,t){let i=e.length;for(;;){let r=e.indexOf(n,t);if(r===-1)return r;if(r===0||e.charCodeAt(r-1)<=32){let o=n.length;if(r+o===i||e.charCodeAt(r+o)<=32)return r}t=r+1}}var Ky="ng-template";function RD(e,n,t,i){let r=0;if(i){for(;r<n.length&&typeof n[r]=="string";r+=2)if(n[r]==="class"&&AD(n[r+1].toLowerCase(),t,0)!==-1)return!0}else if(cp(e))return!1;if(r=n.indexOf(1,r),r>-1){let o;for(;++r<n.length&&typeof(o=n[r])=="string";)if(o.toLowerCase()===t)return!0}return!1}function cp(e){return e.type===4&&e.value!==Ky}function OD(e,n,t){let i=e.type===4&&!t?Ky:e.value;return n===i}function FD(e,n,t){let i=4,r=e.attrs,o=r!==null?jD(r):0,a=!1;for(let s=0;s<n.length;s++){let l=n[s];if(typeof l=="number"){if(!a&&!yn(i)&&!yn(l))return!1;if(a&&yn(l))continue;a=!1,i=l|i&1;continue}if(!a)if(i&4){if(i=2|i&1,l!==""&&!OD(e,l,t)||l===""&&n.length===1){if(yn(i))return!1;a=!0}}else if(i&8){if(r===null||!RD(e,r,l,t)){if(yn(i))return!1;a=!0}}else{let c=n[++s],d=PD(l,r,cp(e),t);if(d===-1){if(yn(i))return!1;a=!0;continue}if(c!==""){let m;if(d>o?m="":m=r[d+1].toLowerCase(),i&2&&c!==m){if(yn(i))return!1;a=!0}}}}return yn(i)||a}function yn(e){return(e&1)===0}function PD(e,n,t,i){if(n===null)return-1;let r=0;if(i||!t){let o=!1;for(;r<n.length;){let a=n[r];if(a===e)return r;if(a===3||a===6)o=!0;else if(a===1||a===2){let s=n[++r];for(;typeof s=="string";)s=n[++r];continue}else{if(a===4)break;if(a===0){r+=4;continue}}r+=o?1:2}return-1}else return VD(n,e)}function Yy(e,n,t=!1){for(let i=0;i<n.length;i++)if(FD(e,n[i],t))return!0;return!1}function LD(e){let n=e.attrs;if(n!=null){let t=n.indexOf(5);if((t&1)===0)return n[t+1]}return null}function jD(e){for(let n=0;n<e.length;n++){let t=e[n];if(dy(t))return n}return e.length}function VD(e,n){let t=e.indexOf(4);if(t>-1)for(t++;t<e.length;){let i=e[t];if(typeof i=="number")return-1;if(i===n)return t;t++}return-1}function BD(e,n){e:for(let t=0;t<n.length;t++){let i=n[t];if(e.length===i.length){for(let r=0;r<e.length;r++)if(e[r]!==i[r])continue e;return!0}}return!1}function Av(e,n){return e?":not("+n.trim()+")":n}function zD(e){let n=e[0],t=1,i=2,r="",o=!1;for(;t<e.length;){let a=e[t];if(typeof a=="string")if(i&2){let s=e[++t];r+="["+a+(s.length>0?'="'+s+'"':"")+"]"}else i&8?r+="."+a:i&4&&(r+=" "+a);else r!==""&&!yn(a)&&(n+=Av(o,r),r=""),i=a,o=o||!yn(i);t++}return r!==""&&(n+=Av(o,r)),n}function UD(e){return e.map(zD).join(",")}function HD(e){let n=[],t=[],i=1,r=2;for(;i<e.length;){let o=e[i];if(typeof o=="string")r===2?o!==""&&n.push(o,e[++i]):r===8&&t.push(o);else{if(!yn(r))break;r=o}i++}return t.length&&n.push(1,...t),n}var Dt={},An=(function(e){return e[e.Important=1]="Important",e[e.DashCase=2]="DashCase",e})(An||{}),$D;function dp(e,n){return $D(e,n)}var up=new Set;var tz=typeof document<"u"&&typeof document?.documentElement?.getAnimations=="function";var yc=new WeakMap;function Zy(e){return e?e[Mi]??e:null}var fo=new WeakSet;function GD(e,n,t){let i=yc.get(e);if(!i||i.length===0)return;let r=n.parentNode,o=n.previousSibling,a=Zy(t);for(let s=i.length-1;s>=0;s--){let{el:l,declarationView:c}=i[s],d=l.parentNode;l===n?(i.splice(s,1),fo.add(l),l.dispatchEvent(new CustomEvent("animationend",{detail:{cancel:!0}}))):o&&l===o?(i.splice(s,1),l.dispatchEvent(new CustomEvent("animationend",{detail:{cancel:!0}})),l.parentNode?.removeChild(l)):d&&r&&d!==r&&(a===null||c===null||a===c)&&(i.splice(s,1),l.dispatchEvent(new CustomEvent("animationend",{detail:{cancel:!0}})),l.parentNode?.removeChild(l))}i.length===0&&yc.delete(e)}function qD(e,n,t){let i=Zy(t),r=yc.get(e);r?r.some(o=>o.el===n)||r.push({el:n,declarationView:i}):yc.set(e,[{el:n,declarationView:i}])}var Pc=(function(e){return e[e.CHANGE_DETECTION=0]="CHANGE_DETECTION",e[e.AFTER_NEXT_RENDER=1]="AFTER_NEXT_RENDER",e})(Pc||{}),si=new _(""),Rv=new Set;function Ri(e){Rv.has(e)||(Rv.add(e),performance?.mark?.("mark_feature_usage",{detail:{feature:e}}))}var mp=(()=>{class e{impl=null;execute(){this.impl?.execute()}static \u0275prov=oe({token:e,providedIn:"root",factory:()=>new e})}return e})(),fp=[0,1,2,3],Qy=(()=>{class e{ngZone=u(q);scheduler=u(Mn);errorHandler=u(bt,{optional:!0});sequences=new Set;deferredRegistrations=new Set;executing=!1;constructor(){u(si,{optional:!0})}execute(){let t=this.sequences.size>0;t&&Te(ye.AfterRenderHooksStart),this.executing=!0;for(let i of fp)for(let r of this.sequences)if(!(r.erroredOrDestroyed||!r.hooks[i]))try{r.pipelinedValue=this.ngZone.runOutsideAngular(()=>this.maybeTrace(()=>{let o=r.hooks[i];return o(r.pipelinedValue)},r.snapshot))}catch(o){r.erroredOrDestroyed=!0,this.errorHandler?.handleError(o)}this.executing=!1;for(let i of this.sequences)i.afterRun(),i.once&&(this.sequences.delete(i),i.destroy());for(let i of this.deferredRegistrations)this.sequences.add(i);this.deferredRegistrations.size>0&&this.scheduler.notify(7),this.deferredRegistrations.clear(),t&&Te(ye.AfterRenderHooksEnd)}register(t){let{view:i}=t;i!==void 0?((i[mr]??=[]).push(t),hr(i),i[G]|=4096):this.addSequence(t)}addSequence(t){this.executing?this.deferredRegistrations.add(t):this.sequences.add(t),this.scheduler.notify(7)}unregister(t){this.executing&&this.sequences.has(t)?(t.erroredOrDestroyed=!0,t.pipelinedValue=void 0,t.once=!0):(this.sequences.delete(t),this.deferredRegistrations.delete(t))}maybeTrace(t,i){return i?i.run(Pc.AFTER_NEXT_RENDER,t):t()}static \u0275prov=oe({token:e,providedIn:"root",factory:()=>new e})}return e})(),_c=class{impl;hooks;view;once;snapshot;erroredOrDestroyed=!1;pipelinedValue=void 0;unregisterOnDestroy;constructor(n,t,i,r,o,a=null){this.impl=n,this.hooks=t,this.view=i,this.once=r,this.snapshot=a,this.unregisterOnDestroy=o?.onDestroy(()=>this.destroy())}afterRun(){this.erroredOrDestroyed=!1,this.pipelinedValue=void 0,this.snapshot?.dispose(),this.snapshot=null}destroy(){this.impl.unregister(this),this.unregisterOnDestroy?.();let n=this.view?.[mr];n&&(this.view[mr]=n.filter(t=>t!==this))}};var Af=null,Xy=null;function Ov(e,n,t,i){Af?.maybeQueueEnterAnimation(e,n,t,i)}function Fv(e,n,t,i){Af===null?i(!1):Af.runLeaveAnimationsWithCallback(e,n,t,i)}function WD(e){Xy?.initViewDetachAnimations(e)}function KD(e){Xy?.clearViewDetachAnimations(e)}function po(e,n,t,i,r,o,a,s){if(r!=null){let l,c=!1;nn(r)?l=r:Jn(r)&&(c=!0,r=r[gn]);let d=pt(r);e===0&&i!==null?(Ov(s,i,o,t),a==null?Uy(n,i,d):yr(n,i,d,a||null,!0)):e===1&&i!==null?(yr(n,i,d,a||null,!0),GD(o,d,s),fo.has(d)||Ov(s,i,o,t)):e===2?(s?.[jb]?.leave?.has(o.index)&&qD(o,d,s),fo.delete(d),Fv(s,o,t,m=>{if(fo.has(d)){fo.delete(d);return}Hy(n,d,c,m)})):e===3&&(fo.delete(d),Fv(s,o,t,()=>{n.destroyNode(d)})),l!=null&&oI(n,e,t,l,o,i,a)}}function YD(e,n){Jy(e,n),n[gn]=null,n[at]=null}function ZD(e,n,t,i,r,o){i[gn]=r,i[at]=n,jc(e,i,t,1,r,o)}function Jy(e,n){n[bn].changeDetectionScheduler?.notify(9),jc(e,n,n[Re],2,null,null)}function QD(e){let n=e[ao];if(!n)return lf(e[L],e);for(;n;){let t=null;if(Jn(n))t=n[ao];else{let i=n[Ke];i&&(t=i)}if(!t){for(;n&&!n[tn]&&n!==e;)Jn(n)&&lf(n[L],n),n=n[qe];n===null&&(n=e),Jn(n)&&lf(n[L],n),t=n&&n[tn]}n=t}}function pp(e,n){let t=e[fr],i=t.indexOf(n);t.splice(i,1)}function Lc(e,n){if(pr(n))return;let t=n[Re];t.destroyNode&&jc(e,n,t,3,null,null),QD(n)}function lf(e,n){if(pr(n))return;let t=N(null);try{n[G]&=-129,n[G]|=256,n[zt]&&gi(n[zt]),JD(e,n),XD(e,n),n[L].type===1&&n[Re].destroy();let i=n[Xn];if(i!==null&&nn(n[qe])){i!==n[qe]&&pp(i,n);let r=n[Tn];r!==null&&r.detachView(e)}_f(n)}finally{N(t)}}function XD(e,n){let t=e.cleanup,i=n[oo];if(t!==null)for(let a=0;a<t.length-1;a+=2)if(typeof t[a]=="string"){let s=t[a+3];s>=0?i[s]():i[-s].unsubscribe(),a+=2}else{let s=i[t[a+1]];t[a].call(s)}i!==null&&(n[oo]=null);let r=n[Yn];if(r!==null){n[Yn]=null;for(let a=0;a<r.length;a++){let s=r[a];s()}}let o=n[Zn];if(o!==null){n[Zn]=null;for(let a of o)a.destroy()}}function JD(e,n){let t;if(e!=null&&(t=e.destroyHooks)!=null)for(let i=0;i<t.length;i+=2){let r=n[t[i]];if(!(r instanceof _r)){let o=t[i+1];if(Array.isArray(o))for(let a=0;a<o.length;a+=2){let s=r[o[a]],l=o[a+1];Te(ye.LifecycleHookStart,s,l);try{l.call(s)}finally{Te(ye.LifecycleHookEnd,s,l)}}else{Te(ye.LifecycleHookStart,r,o);try{o.call(r)}finally{Te(ye.LifecycleHookEnd,r,o)}}}}}function e_(e,n,t){if(n===null)throw new E(510,!1);return eI(e,n.parent,t)}function eI(e,n,t){let i=n;for(;i!==null&&i.type&168;)n=i,i=n.parent;if(i===null)return t[gn];if(ei(i)){let{encapsulation:r}=e.data[i.directiveStart+i.componentOffset];if(r===xn.None||r===xn.Emulated)return null}return Rt(i,t)}function t_(e,n,t){return nI(e,n,t)}function tI(e,n,t){return e.type&40?Rt(e,t):null}var nI=tI,Pv;function hp(e,n,t,i){let r=e_(e,i,n),o=n[Re],a=i.parent||n[at],s=t_(a,i,n);if(r!=null)if(Array.isArray(t))for(let l=0;l<t.length;l++)kv(o,r,t[l],s,!1);else kv(o,r,t,s,!1);Pv!==void 0&&Pv(o,i,n,t,r)}function Fa(e,n){if(n!==null){let t=n.type;if(t&3)return Rt(n,e);if(t&4)return Rf(-1,e[n.index]);if(t&8){let i=n.child;if(i!==null)return Fa(e,i);{let r=e[n.index];return nn(r)?Rf(-1,r):pt(r)}}else{if(t&128)return Fa(e,n.next);if(t&32)return dp(n,e)()||pt(e[n.index]);{let i=n_(e,n);if(i!==null){if(Array.isArray(i))return i[0];let r=Qn(e[ft]);return Fa(r,i)}else return Fa(e,n.next)}}}return null}function n_(e,n){if(n!==null){let i=e[ft][at],r=n.projection;return i.projection[r]}return null}function Rf(e,n){let t=Ke+e+1;if(t<n.length){let i=n[t],r=i[L].firstChild;if(r!==null)return Fa(i,r)}return n[Ni]}function gp(e,n,t,i,r,o,a){for(;t!=null;){let s=i[Nn];if(t.type===128){t=t.next;continue}let l=i[t.index],c=t.type;if(a&&n===0&&(l&&bo(pt(l),i),t.flags|=2),!Oc(t))if(c&8)gp(e,n,t.child,i,r,o,!1),po(n,e,s,r,l,t,o,i);else if(c&32){let d=dp(t,i),m;for(;m=d();)po(n,e,s,r,m,t,o,i);po(n,e,s,r,l,t,o,i)}else c&16?i_(e,n,i,t,r,o):po(n,e,s,r,l,t,o,i);t=a?t.projectionNext:t.next}}function jc(e,n,t,i,r,o){e.type===3?iI(t,i,n,r,o):gp(t,i,e.firstChild,n,r,o,!1)}function iI(e,n,t,i,r){let a=t[L].firstChild,s=a.next,l=pt(t[a.index]),c=pt(t[s.index]),d=s.index+1,m=t[d];if(n===1||n===0)i!==null&&(m&&m.hasChildNodes()?yr(e,i,m,r,!0):(yr(e,i,l,r,!0),yr(e,i,c,r,!0)));else if(n===2){if(m||(m=document.createDocumentFragment(),t[d]=m),l&&l.parentNode===m)return;let p=l;for(;p!==null;){let f=p.nextSibling;if(m.appendChild(p),p===c)break;p=f}}}function rI(e,n,t){let i=n[Re],r=e_(e,t,n),o=t.parent||n[at],a=t_(o,t,n);i_(i,0,n,t,r,a)}function i_(e,n,t,i,r,o){let a=t[ft],l=a[at].projection[i.projection];if(Array.isArray(l))for(let c=0;c<l.length;c++){let d=l[c];po(n,e,t[Nn],r,d,i,o,t)}else{let c=l,d=a[qe];Sy(i)&&(c.flags|=128),gp(e,n,c,d,r,o,!0)}}function oI(e,n,t,i,r,o,a){let s=i[Ni],l=pt(i);if(s!==l&&po(n,e,t,o,s,r,a),(i[G]&4)===0)for(let c=Ke;c<i.length;c++){let d=i[c];jc(d[L],d,e,n,o,s)}}function aI(e,n,t,i,r){if(n)r?e.addClass(t,i):e.removeClass(t,i);else{let o=i.indexOf("-")===-1?void 0:An.DashCase;r==null?e.removeStyle(t,i,o):(typeof r=="string"&&r.endsWith("!important")&&(r=r.slice(0,-10),o|=An.Important),e.setStyle(t,i,r,o))}}function bp(e,n,t,i,r,o,a,s,l,c,d){let m=Be+i,p=m+r,f=sI(m,p),h=typeof c=="function"?c():c;return f[L]={type:e,blueprint:f,template:t,queries:null,viewQuery:s,declTNode:n,data:f.slice().fill(null,m),bindingStartIndex:m,expandoStartIndex:p,hostBindingOpCodes:null,firstCreatePass:!0,firstUpdatePass:!0,staticViewQueries:!1,staticContentQueries:!1,preOrderHooks:null,preOrderCheckHooks:null,contentHooks:null,contentCheckHooks:null,viewHooks:null,viewCheckHooks:null,destroyHooks:null,cleanup:null,contentQueries:null,components:null,directiveRegistry:typeof o=="function"?o():o,pipeRegistry:typeof a=="function"?a():a,firstChild:null,schemas:l,consts:h,incompleteFirstPass:!1,ssrId:d}}function sI(e,n){let t=[];for(let i=0;i<n;i++)t.push(i<e?null:Dt);return t}function lI(e){let n=e.tView;return n===null||n.incompleteFirstPass?e.tView=bp(1,null,e.template,e.decls,e.vars,e.directiveDefs,e.pipeDefs,e.viewQuery,e.schemas,e.consts,e.id):n}function vp(e,n,t,i,r,o,a,s,l,c,d){let m=n.blueprint.slice();return m[gn]=r,m[G]=i|4|128|8|64|1024,(c!==null||e&&e[G]&2048)&&(m[G]|=2048),jm(m),m[qe]=m[Mi]=e,m[We]=t,m[bn]=a||e&&e[bn],m[Re]=s||e&&e[Re],m[Nn]=l||e&&e[Nn]||null,m[at]=o,m[Ea]=QE(),m[Ii]=d,m[Am]=c,m[ft]=n.type==2?e[ft]:m,m}function cI(e,n,t){let i=Rt(n,e),r=lI(t),o=e[bn].rendererFactory,a=yp(e,vp(e,r,null,r_(t),i,n,null,o.createRenderer(i,t),null,null,null));return e[n.index]=a}function r_(e){let n=16;return e.onPush&&(n=64),n}function o_(e,n,t,i){if(t===0)return-1;let r=n.length;for(let o=0;o<t;o++)n.push(i),e.blueprint.push(i),e.data.push(null);return r}function yp(e,n){return e[ao]?e[km][tn]=n:e[ao]=n,e[km]=n,n}function C(e=1){a_(Le(),B(),vn()+e,!1)}function a_(e,n,t,i){if(!i)if((n[G]&3)===3){let o=e.preOrderCheckHooks;o!==null&&dc(n,o,t)}else{let o=e.preOrderHooks;o!==null&&uc(n,o,0,t)}Ti(t)}var Wa=(function(e){return e[e.None=0]="None",e[e.SignalBased=1]="SignalBased",e[e.HasDecoratorInputTransform=2]="HasDecoratorInputTransform",e})(Wa||{});function xr(e,n,t,i){let r=N(null);try{let[o,a,s]=e.inputs[t],l=null;(a&Wa.SignalBased)!==0&&(l=n[o][Ze]),l!==null&&l.transformFn!==void 0?i=l.transformFn(i):s!==null&&(i=s.call(n,i)),e.setInput!==null?e.setInput(n,l,i,t,o):oy(n,l,o,i)}finally{N(r)}}function s_(e,n,t,i,r){let o=vn(),a=i&2;try{Ti(-1),a&&n.length>Be&&a_(e,n,Be,!1);let s=a?ye.TemplateUpdateStart:ye.TemplateCreateStart;Te(s,r,t),t(i,r)}finally{Ti(o);let s=a?ye.TemplateUpdateEnd:ye.TemplateCreateEnd;Te(s,r,t)}}function _p(e,n,t){d_(e,n,t),(t.flags&64)===64&&u_(e,n,t)}function Ka(e,n,t=Rt){let i=n.localNames;if(i!==null){let r=n.index+1;for(let o=0;o<i.length;o+=2){let a=i[o+1],s=a===-1?t(n,e):e[a];e[r++]=s}}}function dI(e,n,t,i){let o=i.get(Ay,ky)||t===xn.ShadowDom||t===xn.ExperimentalIsolatedShadowDom,a=e.selectRootElement(n,o);return uI(a),a}function uI(e){mI(e)}var mI=()=>null;function fI(e){return e==="class"?"className":e==="for"?"htmlFor":e==="formaction"?"formAction":e==="innerHtml"?"innerHTML":e==="readonly"?"readOnly":e==="tabindex"?"tabIndex":e}function pI(e,n,t,i,r,o){let a=n[L];if(Cp(e,a,n,t,i)){ei(e)&&hI(n,e.index);return}e.type&3&&(t=fI(t)),l_(e,n,t,i,r,o)}function l_(e,n,t,i,r,o){if(e.type&3){let a=Rt(e,n);i=o!=null?o(i,e.value||"",t):i,i=c_(t,a,i),r.setProperty(a,t,i)}else e.type&12}function c_(e,n,t,i=!1){return e==="src"&&(n.tagName==="IMG"||n.tagName==="VIDEO")?t==null?i?t:"":Gt(t):t}function hI(e,n){let t=rn(n,e);t[G]&16||(t[G]|=64)}function d_(e,n,t){let i=t.directiveStart,r=t.directiveEnd;ei(t)&&cI(n,t,e.data[i+t.componentOffset]),e.firstCreatePass||vc(t,n);let o=t.initialInputs;for(let a=i;a<r;a++){let s=e.data[a],l=ja(n,e,a,t);if(bo(l,n),o!==null&&vI(n,a-i,l,s,t,o),ti(s)){let c=rn(t.index,n);c[We]=ja(n,e,a,t)}}}function u_(e,n,t){let i=t.directiveStart,r=t.directiveEnd,o=t.index,a=ev();try{Ti(o);for(let s=i;s<r;s++){let l=e.data[s],c=n[s];Xl(s),(l.hostBindings!==null||l.hostVars!==0||l.hostAttrs!==null)&&gI(l,c)}}finally{Ti(-1),Xl(a)}}function gI(e,n){e.hostBindings!==null&&e.hostBindings(1,n)}function xp(e,n){let t=e.directiveRegistry,i=null;if(t)for(let r=0;r<t.length;r++){let o=t[r];Yy(n,o.selectors,!1)&&(i??=[],ti(o)?i.unshift(o):i.push(o))}return i}function bI(e,n,t,i,r,o){let a=Rt(e,n);i=c_(t,a,i,!0),CD(n[Re],a,o,e.value,t,i,r)}function vI(e,n,t,i,r,o){let a=o[n];if(a!==null)for(let s=0;s<a.length;s+=2){let l=a[s],c=a[s+1];xr(i,t,l,c)}}function wp(e,n,t,i,r){let o=Be+t,a=n[L],s=r(a,n,e,i,t);n[o]=s,uo(e,!0);let l=e.type===2;return l?($y(n[Re],s,e),(qb()===0||lo(e))&&bo(s,n),Wb()):bo(s,n),nc()&&(!l||!Oc(e))&&hp(a,n,s,e),e}function Sp(e){let n=e;return Wm()?Km():(n=n.parent,uo(n,!1)),n}function yI(e,n){let t=e[Nn];if(!t)return;let i;try{i=t.get(Ht,null)}catch(r){i=null}i?.(n)}function Cp(e,n,t,i,r){let o=e.inputs?.[i],a=e.hostDirectiveInputs?.[i],s=!1;if(a)for(let l=0;l<a.length;l+=2){let c=a[l],d=a[l+1],m=n.data[c];xr(m,t[c],d,r),s=!0}if(o)for(let l of o){let c=t[l],d=n.data[l];xr(d,c,i,r),s=!0}return s}function _I(e,n,t,i,r,o){let a=null,s=null,l=null,c=!1,d=e.directiveToIndex.get(i.type);if(typeof d=="number"?a=d:[a,s,l]=d,s!==null&&l!==null&&e.hostDirectiveInputs&&Object.hasOwn(e.hostDirectiveInputs,r)){let m=e.hostDirectiveInputs[r];for(let p=0;p<m.length;p+=2){let f=m[p];if(f>=s&&f<=l){let h=n.data[f],g=m[p+1];xr(h,t[f],g,o),c=!0}else if(f>l)break}}return a!==null&&Object.hasOwn(i.inputs,r)&&(xr(i,t[a],r,o),c=!0),c}function xI(e,n){let t=rn(n,e),i=t[L];wI(i,t);let r=t[gn];r!==null&&t[Ii]===null&&(t[Ii]=wf(r,t[Nn])),Te(ye.ComponentStart);try{Ep(i,t,t[We])}finally{Te(ye.ComponentEnd,t[We])}}function wI(e,n){for(let t=n.length;t<e.blueprint.length;t++)n.push(e.blueprint[t])}function Ep(e,n,t){ec(n);try{let i=e.viewQuery;i!==null&&Sf(1,i,t);let r=e.template;r!==null&&s_(e,n,r,1,t),e.firstCreatePass&&(e.firstCreatePass=!1),n[Tn]?.finishViewCreation(e),e.staticContentQueries&&Ry(e,n),e.staticViewQueries&&Sf(2,e.viewQuery,t);let o=e.components;o!==null&&SI(n,o)}catch(i){throw e.firstCreatePass&&(e.incompleteFirstPass=!0,e.firstCreatePass=!1),i}finally{n[G]&=-5,tc()}}function SI(e,n){for(let t=0;t<n.length;t++)xI(e,n[t])}function Ya(e,n,t,i){let r=N(null);try{let o=n.tView,a=vp(e,o,t,16,null,n,null,null,i?.injector??null,i?.embeddedViewInjector??null,i?.dehydratedView??null),s=e[n.index];a[Xn]=s;let l=e[Tn];return l!==null&&(a[Tn]=l.createEmbeddedView(o)),Ep(o,a,t),a}finally{N(r)}}function vo(e,n){return!n||n.firstChild===null||Sy(e)}function Va(e,n,t,i,r=!1){if(e.type===3){let o=e.firstChild,a=o.next,s=pt(n[o.index]),l=pt(n[a.index]),c=s;for(;c!==null&&(i.push(c),c!==l);)c=c.nextSibling;return i}for(;t!==null;){if(t.type===128){t=r?t.projectionNext:t.next;continue}let o=n[t.index];if(o!==null)if(nn(o)){let s=o[Ni];s!==o[gn]&&i.push(pt(o)),o[G]&4||m_(o,i),i.push(s)}else i.push(pt(o));let a=t.type;if(a&8)Va(e,n,t.child,i);else if(a&32){let s=dp(t,n),l;for(;l=s();)i.push(l)}else if(a&16){let s=n_(n,t);if(Array.isArray(s))i.push(...s);else{let l=Qn(n[ft]);Va(l[L],l,s,i,!0)}}t=r?t.projectionNext:t.next}return i}function m_(e,n){for(let t=Ke;t<e.length;t++){let i=e[t],r=i[L].firstChild;r!==null&&Va(i[L],i,r,n)}}function f_(e){if(e[mr]!==null){for(let n of e[mr])n.impl.addSequence(n);e[mr].length=0}}var p_=[];function CI(e){return e[zt]??EI(e)}function EI(e){let n=p_.pop()??Object.create(II);return n.lView=e,n}function DI(e){e.lView[zt]!==e&&(e.lView=null,p_.push(e))}var II=$(v({},fi),{consumerIsAlwaysLive:!0,kind:"template",consumerMarkedDirty:e=>{hr(e.lView)},consumerOnSignalRead(){this.lView[zt]=this}});function MI(e){let n=e[zt]??Object.create(NI);return n.lView=e,n}var NI=$(v({},fi),{consumerIsAlwaysLive:!0,kind:"template",consumerMarkedDirty:e=>{let n=Qn(e.lView);for(;n&&!h_(n[L]);)n=Qn(n);n&&Vm(n)},consumerOnSignalRead(){this.lView[zt]=this}});function h_(e){return e.type!==2}function g_(e){if(e[Zn]===null)return;let n=!0;for(;n;){let t=!1;for(let i of e[Zn])if(i.dirty&&(t=!0,i.zone===null||Zone.current===i.zone?i.run():i.zone.run(()=>i.run()),e[Zn]===null))return;n=t&&!!(e[G]&4096)}}var TI=100;function b_(e,n=0){let i=e[bn].rendererFactory,r=!1;r||i.begin?.();try{kI(e,n)}finally{r||i.end?.()}}function kI(e,n){let t=Ym();try{ba(!0),Of(e,n);let i=0;for(;Ia(e);){if(i===TI)throw new E(103,!1);i++,Of(e,1)}}finally{ba(t)}}function AI(e,n,t,i){if(pr(n))return;let r=n[G],o=!1,a=!1;ec(n);let s=!0,l=null,c=null;o||(h_(e)?(c=CI(n),l=qn(c)):Xs()===null?(s=!1,c=MI(n),l=qn(c)):n[zt]&&(gi(n[zt]),n[zt]=null));try{jm(n),Qb(e.bindingStartIndex),t!==null&&s_(e,n,t,2,i);let d=(r&3)===3;if(!o)if(d){let f=e.preOrderCheckHooks;f!==null&&dc(n,f,null)}else{let f=e.preOrderHooks;f!==null&&uc(n,f,0,null),of(n,0)}if(a||RI(n),g_(n),y_(n,0),e.contentQueries!==null&&Ry(e,n),!o)if(d){let f=e.contentCheckHooks;f!==null&&dc(n,f)}else{let f=e.contentHooks;f!==null&&uc(n,f,1),of(n,1)}FI(e,n);let m=e.components;m!==null&&x_(n,m,0);let p=e.viewQuery;if(p!==null&&Sf(2,p,i),!o)if(d){let f=e.viewCheckHooks;f!==null&&dc(n,f)}else{let f=e.viewHooks;f!==null&&uc(n,f,2),of(n,2)}if(e.firstUpdatePass===!0&&(e.firstUpdatePass=!1),n[$l]){for(let f of n[$l])f();n[$l]=null}o||(f_(n),n[G]&=-73)}catch(d){v_(n,d,!o)}finally{c!==null&&(hi(c,l),s&&DI(c)),tc()}}function v_(e,n,t=!1){let i=!1,r=n,o=e,a=N(null);try{for(;o!==null;){if(nn(o)){o=o[qe];continue}let s=o[so];if(s)try{let l=e[ft][We],c=l?.constructor,d={declarationInstance:l,declarationType:c,caughtBy:s},m=N(null);try{s(mv(r),d)}finally{N(m)}i=!0;break}catch(l){r=l}o=o[qe]}}finally{N(a)}if(!i)throw t&&hr(e),r}function y_(e,n){for(let t=Ey(e);t!==null;t=Dy(t))for(let i=Ke;i<t.length;i++){let r=t[i];__(r,n)}}function RI(e){for(let n=Ey(e);n!==null;n=Dy(n)){if(!(n[G]&2))continue;let t=n[fr];for(let i=0;i<t.length;i++){let r=t[i];Vm(r)}}}function OI(e,n,t){Te(ye.ComponentStart);let i=rn(n,e);try{__(i,t)}finally{Te(ye.ComponentEnd,i[We])}}function __(e,n){Wl(e)&&Of(e,n)}function Of(e,n){let i=e[L],r=e[G],o=e[zt],a=!!(n===0&&r&16);if(a||=!!(r&64&&n===0),a||=!!(r&1024),a||=!!(o?.dirty&&Ur(o)),a||=!1,o&&(o.dirty=!1),e[G]&=-5121,a)AI(i,e,i.template,e[We]);else if(r&4096){let s=N(null);try{try{g_(e)}catch(c){v_(e,c,!0)}y_(e,1);let l=i.components;l!==null&&x_(e,l,1),f_(e)}finally{N(s)}}}function x_(e,n,t){for(let i=0;i<n.length;i++)OI(e,n[i],t)}function FI(e,n){let t=e.hostBindingOpCodes;if(t!==null)try{for(let i=0;i<t.length;i++){let r=t[i];if(r<0)Ti(~r);else{let o=r,a=t[++i],s=t[++i];Jb(a,o);let l=n[o];Te(ye.HostBindingsUpdateStart,l);try{s(2,l)}finally{Te(ye.HostBindingsUpdateEnd,l)}}}}finally{Ti(-1)}}function Dp(e,n){let t=Ym()?64:1088;for(e[bn].changeDetectionScheduler?.notify(n);e;){e[G]|=t;let i=Qn(e);if(co(e)&&!i)return e;e=i}return null}function w_(e,n,t,i){return[e,!0,0,n,null,i,null,t,null,null]}function S_(e,n){let t=Ke+n;if(t<e.length)return e[t]}function Za(e,n,t,i=!0){let r=n[L];if(PI(r,n,e,t),i){let a=Rf(t,e),s=n[Re],l=s.parentNode(e[Ni]);l!==null&&ZD(r,e[at],s,n,l,a)}let o=n[Ii];o!==null&&o.firstChild!==null&&(o.firstChild=null)}function C_(e,n){let t=Ba(e,n);return t!==void 0&&Lc(t[L],t),t}function Ba(e,n){if(e.length<=Ke)return;let t=Ke+n,i=e[t];if(i){let r=i[Xn];r!==null&&r!==e&&pp(r,i),n>0&&(e[t-1][tn]=i[tn]);let o=Sa(e,Ke+n);YD(i[L],i);let a=o[Tn];a!==null&&a.detachView(o[L]),i[qe]=null,i[tn]=null,i[G]&=-129}return i}function PI(e,n,t,i){let r=Ke+i,o=t.length;i>0&&(t[r-1][tn]=n),i<o-Ke?(n[tn]=t[r],Em(t,Ke+i,n)):(t.push(n),n[tn]=null),n[qe]=t;let a=n[Xn];a!==null&&t!==a&&E_(a,n);let s=n[Tn];s!==null&&s.insertView(e),Kl(n),n[G]|=128}function E_(e,n){let t=e[fr],i=n[qe];if(Jn(i))e[G]|=2;else{let r=i[qe][ft];n[ft]!==r&&(e[G]|=2)}t===null?e[fr]=[n]:t.push(n)}var Ai=class{_lView;_cdRefInjectingView;_appRef=null;_attachedToViewContainer=!1;exhaustive;get rootNodes(){let n=this._lView,t=n[L];return Va(t,n,t.firstChild,[])}constructor(n,t){this._lView=n,this._cdRefInjectingView=t}get context(){return this._lView[We]}set context(n){this._lView[We]=n}get destroyed(){return pr(this._lView)}destroy(){if(this._appRef)this._appRef.detachView(this);else if(this._attachedToViewContainer){let n=this._lView[qe];if(nn(n)){let t=n[Da],i=t?t.indexOf(this):-1;i>-1&&(Ba(n,i),Sa(t,i))}this._attachedToViewContainer=!1}Lc(this._lView[L],this._lView)}onDestroy(n){Yl(this._lView,n)}markForCheck(){Dp(this._cdRefInjectingView||this._lView,4)}detach(){this._lView[G]&=-129}reattach(){Kl(this._lView),this._lView[G]|=128}detectChanges(){this._lView[G]|=1024,b_(this._lView)}checkNoChanges(){}attachToViewContainerRef(){if(this._appRef)throw new E(902,!1);this._attachedToViewContainer=!0}detachFromAppRef(){this._appRef=null;let n=co(this._lView),t=this._lView[Xn];t!==null&&!n&&pp(t,this._lView),Jy(this._lView[L],this._lView)}attachToAppRef(n){if(this._attachedToViewContainer)throw new E(902,!1);this._appRef=n;let t=co(this._lView),i=this._lView[Xn];i!==null&&!t&&E_(i,this._lView),Kl(this._lView)}};var Et=(()=>{class e{_declarationLView;_declarationTContainer;elementRef;static __NG_ELEMENT_ID__=LI;constructor(t,i,r){this._declarationLView=t,this._declarationTContainer=i,this.elementRef=r}get ssrId(){return this._declarationTContainer.tView?.ssrId||null}createEmbeddedView(t,i){return this.createEmbeddedViewImpl(t,i)}createEmbeddedViewImpl(t,i,r){let o=Ya(this._declarationLView,this._declarationTContainer,t,{embeddedViewInjector:i,dehydratedView:r});return new Ai(o)}}return e})();function LI(){return Vc(st(),B())}function Vc(e,n){return e.type&4?new Et(n,e,wo(e,n)):null}function So(e,n,t,i,r){let o=e.data[n];if(o===null)o=jI(e,n,t,i,r),Xb()&&(o.flags|=32);else if(o.type&64){o.type=t,o.value=i,o.attrs=r;let a=Kb();o.injectorIndex=a===null?-1:a.injectorIndex}return uo(o,!0),o}function jI(e,n,t,i,r){let o=qm(),a=Wm(),s=a?o:o&&o.parent,l=e.data[n]=BI(e,s,t,n,i,r);return VI(e,l,o,a),l}function VI(e,n,t,i){e.firstChild===null&&(e.firstChild=n),t!==null&&(i?t.child==null&&n.parent!==null&&(t.child=n):t.next===null&&(t.next=n,n.prev=t))}function BI(e,n,t,i,r,o){let a=n?n.injectorIndex:-1,s=0;return Hm()&&(s|=128),{type:t,index:i,insertBeforeIndex:null,injectorIndex:a,directiveStart:-1,directiveEnd:-1,directiveStylingLast:-1,componentOffset:-1,controlDirectiveIndex:-1,customControlIndex:-1,propertyBindings:null,flags:s,providerIndexes:0,value:r,namespace:Xm(),attrs:o,mergedAttrs:null,localNames:null,initialInputs:null,inputs:null,hostDirectiveInputs:null,outputs:null,hostDirectiveOutputs:null,directiveToIndex:null,tView:null,next:null,prev:null,projectionNext:null,child:null,parent:n,projection:null,styles:null,stylesWithoutHost:null,residualStyles:void 0,classes:null,classesWithoutHost:null,residualClasses:void 0,classBindings:0,styleBindings:0}}function zI(e){let n=e[Rm]??[],i=e[qe][Re],r=[];for(let o of n)o.data[Ty]!==void 0?r.push(o):UI(o,i);e[Rm]=r}function UI(e,n){let t=0,i=e.firstChild;if(i){let r=e.data[Ny];for(;t<r;){let o=xy(i);Hy(n,i,!1),i=o,t++}}}var HI=()=>null,$I=()=>null;function xc(e,n){return HI(e,n)}function D_(e,n,t){return $I(e,n,t)}var I_=class{},qt=class{},Ue=class{destroyNode=null;static __NG_ELEMENT_ID__=()=>GI()};function GI(){let e=B(),n=st(),t=rn(n.index,e);return(Jn(t)?t:e)[Re]}var M_=(()=>{class e{static \u0275prov=oe({token:e,providedIn:"root",factory:()=>null})}return e})();function N_(e){return e.debugInfo?.className||e.type.name||null}var fc={},wc=class{injector;parentInjector;constructor(n,t){this.injector=n,this.parentInjector=t}get(n,t,i){let r=this.injector.get(n,fc,i);return r!==fc||t===fc?r:this.parentInjector.get(n,t,i)}};function Ip(e,n,t){return e[n]=t}function qI(e,n){return e[n]}function an(e,n,t){if(t===Dt)return!1;let i=e[n];return Object.is(i,t)?!1:(e[n]=t,!0)}function T_(e,n,t,i){let r=an(e,n,t);return an(e,n+1,i)||r}function WI(e,n,t,i,r){let o=T_(e,n,t,i);return an(e,n+2,r)||o}function Pa(e,n,t){return function i(r){let o=i.__ngNativeEl__;o!==void 0&&JE(r,o);let a=ei(e)?rn(e.index,n):n;Dp(a,5);let s=n[We],l=Lv(n,s,t,r),c=i.__ngNextListenerFn__;for(;c;)l=Lv(n,s,c,r)&&l,c=c.__ngNextListenerFn__;return l}}function Lv(e,n,t,i){let r=N(null);try{return Te(ye.OutputStart,n,t),t(i)!==!1}catch(o){return yI(e,o),!1}finally{Te(ye.OutputEnd,n,t),N(r)}}function KI(e,n,t,i,r,o,a,s){let l=lo(e),c=!1,d=null;if(!i&&l&&(d=ZI(n,t,o,e.index)),d!==null){let m=d.__ngLastListenerFn__||d;m.__ngNextListenerFn__=a,d.__ngLastListenerFn__=a,c=!0}else{let m=Rt(e,t),p=i?i(m):m;tD(t,p,o,s),i||(s.__ngNativeEl__=m);let f=r.listen(p,o,s);if(!YI(o)){let h=i?g=>i(pt(g[e.index])):e.index;k_(h,n,t,o,s,f,!1)}}return c}function YI(e){return e.startsWith("animation")||e.startsWith("transition")}function ZI(e,n,t,i){let r=e.cleanup;if(r!=null)for(let o=0;o<r.length-1;o+=2){let a=r[o];if(a===t&&r[o+1]===i){let s=n[oo],l=r[o+2];return s&&s.length>l?s[l]:null}typeof a=="string"&&(o+=2)}return null}function k_(e,n,t,i,r,o,a){let s=n.firstCreatePass?zm(n):null,l=Bm(t),c=l.length;l.push(r,o),s&&s.push(i,e,c,(c+1)*(a?-1:1))}function jv(e,n,t,i,r){let o=null,a=null,s=null,l=!1,c=e.directiveToIndex.get(t.type);if(typeof c=="number"?o=c:[o,a,s]=c,a!==null&&s!==null&&e.hostDirectiveOutputs&&Object.hasOwn(e.hostDirectiveOutputs,i)){let d=e.hostDirectiveOutputs[i];for(let m=0;m<d.length;m+=2){let p=d[m];if(p>=a&&p<=s)l=!0,Sc(e,n,p,d[m+1],i,r);else if(p>s)break}}return Object.hasOwn(t.outputs,i)&&(l=!0,Sc(e,n,o,i,i,r)),l}function Sc(e,n,t,i,r,o){let a=n[t],s=n[L],c=s.data[t].outputs[i],m=a[c].subscribe(o);k_(e.index,s,n,r,o,m,!0)}function Mp(){QI()}function QI(){let e=B(),n=Le(),t=st();if(n.firstCreatePass&&JI(n,t),t.controlDirectiveIndex===-1)return;Ri("NgSignalForms");let i=e[t.controlDirectiveIndex];n.data[t.controlDirectiveIndex].controlDef.create(i,new Cc(e,n,t))}function Np(){XI()}function XI(){let e=B(),n=Le(),t=mo();if(t.controlDirectiveIndex===-1)return;let i=n.data[t.controlDirectiveIndex].controlDef,r=e[t.controlDirectiveIndex];i.update(r,new Cc(e,n,t))}var Cc=class{lView;tView;tNode;hasPassThrough;constructor(n,t,i){this.lView=n,this.tView=t,this.tNode=i,this.hasPassThrough=!!(i.flags&4096)}get customControl(){return this.tNode.customControlIndex!==-1?this.lView[this.tNode.customControlIndex]:void 0}get nativeElement(){return Rt(this.tNode,this.lView)}get descriptor(){return`<${this.tNode.value}>`}listenToCustomControlOutput(n,t){let i=this.tView.data[this.tNode.customControlIndex];jv(this.tNode,this.lView,i,n,Pa(this.tNode,this.lView,t))}listenToCustomControlModel(n){let t=this.tNode.flags&1024?"valueChange":"checkedChange",i=this.tView.data[this.tNode.customControlIndex];jv(this.tNode,this.lView,i,t,Pa(this.tNode,this.lView,n))}setInputOnDirectives(n,t,i){let r=this.tNode.inputs?.[n],o=this.tNode.hostDirectiveInputs?.[n];if(!r&&!o)return!1;let a=!1;if(r)for(let s of r){if(s===this.tNode.controlDirectiveIndex)continue;let l=this.lView[s],c=this.tView.data[s];(!i||i(Bv(l,c,n),l))&&(xr(c,l,n,t),a=!0)}if(o)for(let s=0;s<o.length;s+=2){let l=o[s];if(l===this.tNode.controlDirectiveIndex)continue;let c=this.lView[l],d=o[s+1],m=this.tView.data[l];(!i||i(Bv(c,m,n),c))&&(xr(m,c,d,t),a=!0)}return a}setCustomControlModelInput(n){let t=this.tView.data[this.tNode.customControlIndex],i=this.tNode.flags&1024?"value":"checked";_I(this.tNode,this.tView,this.lView,t,i,n)}customControlHasInput(n){if(this.tNode.customControlIndex===-1)return!1;let t=this.tView.data[this.tNode.customControlIndex];return(t.signalFormsInputPresence??=this._buildCustomControlInputCache(t))[n]===!0}_buildCustomControlInputCache(n){let t={};for(let i in n.inputs)t[i]=!0;if(n.hostDirectives!==null){let i=[...n.hostDirectives];for(;i.length>0;){let r=i.shift();if(typeof r!="function"){for(let a in r.inputs)t[r.inputs[a]]=!0;let o=Vv(r.directive);o!==null&&i.push(...o);continue}for(let o of r()){if(typeof o=="function")continue;if(o.inputs)for(let s=0;s<o.inputs.length;s+=2){let l=o.inputs[s+1]||o.inputs[s];t[l]=!0}let a=Vv(o.directive);a!==null&&i.push(...a)}}}return t}};function Vv(e){return typeof e=="function"&&"\u0275dir"in e?e.\u0275dir.hostDirectives??null:null}function Bv(e,n,t){if(!n.inputs||!Object.hasOwn(n.inputs,t))return;let[i,r]=n.inputs[t];if((r&Wa.SignalBased)!==0){let a=e[i][Ze];return a.value===Rc?void 0:a.value}return e[i]}function JI(e,n,t){for(let r=n.directiveStart;r<n.directiveEnd;r++)if(e.data[r].controlDef){n.controlDirectiveIndex=r;break}if(n.controlDirectiveIndex===-1)return;let i=e.data[n.controlDirectiveIndex].controlDef;if(i.passThroughInput&&(n.inputs?.[i.passThroughInput]?.length??0)>1){n.flags|=4096;return}eM(e,n)}function eM(e,n){for(let t=n.directiveStart;t<n.directiveEnd;t++){let i=e.data[t];if(!(n.directiveToIndex&&!n.directiveToIndex.has(i.type))){if(zv(i,"value")){n.flags|=1024,n.customControlIndex=t;return}if(zv(i,"checked")){n.flags|=2048,n.customControlIndex=t;return}}}if(n.hostDirectiveInputs!==null&&n.hostDirectiveOutputs!==null&&n.directiveToIndex!==null){let t=(i,r)=>{let o=n.hostDirectiveInputs[i],a=n.hostDirectiveOutputs[i+"Change"];if(!o||!a)return!1;for(let s=0;s<o.length;s+=2){let l=o[s];for(let c=0;c<a.length;c+=2){let d=a[c];if(l===d)for(let m of n.directiveToIndex.values()){if(!Array.isArray(m))continue;let[p,f,h]=m;if(l>=f&&l<=h)return n.flags|=r,n.customControlIndex=p,!0}}}return!1};if(t("value",1024)||t("checked",2048))return}}function zv(e,n){return tM(e,n)&&nM(e,n+"Change")}function tM(e,n){return n in e.inputs}function nM(e,n){return n in e.outputs}var Ff=Symbol("BINDING");var Sr=new _("");function Ec(e,n,t){let i=t?e.styles:null,r=t?e.classes:null,o=0;if(n!==null)for(let a=0;a<n.length;a++){let s=n[a];if(typeof s=="number")o=s;else if(o==1)r=Pl(r,s);else if(o==2){let l=s,c=n[++a];i=Pl(i,l+": "+c+";")}}t?e.styles=i:e.stylesWithoutHost=i,t?e.classes=r:e.classesWithoutHost=r}function he(e,n=0){let t=B();if(t===null)return F(e,n);let i=st();return by(i,t,mt(e),n)}function A_(e,n,t,i,r){let o=i===null?null:{"":-1},a=r(e,t);if(a!==null){let s=a,l=null,c=null;for(let d of a)if(d.resolveHostDirectives!==null){[s,l,c]=d.resolveHostDirectives(a);break}oM(e,n,t,s,o,l,c)}o!==null&&i!==null&&iM(t,i,o)}function iM(e,n,t){let i=e.localNames=[];for(let r=0;r<n.length;r+=2){let o=t[n[r+1]];if(o==null)throw new E(-301,!1);i.push(n[r],o)}}function rM(e,n,t){n.componentOffset=t,(e.components??=[]).push(n.index)}function oM(e,n,t,i,r,o,a){let s=i.length,l=null;for(let p=0;p<s;p++){let f=i[p];l===null&&ti(f)&&(l=f,rM(e,t,p)),vf(vc(t,n),e,f.type)}uM(t,e.data.length,s),l?.viewProvidersResolver&&l.viewProvidersResolver(l);for(let p=0;p<s;p++){let f=i[p];f.providersResolver&&f.providersResolver(f)}let c=!1,d=!1,m=o_(e,n,s,null);s>0&&(t.directiveToIndex=new Map);for(let p=0;p<s;p++){let f=i[p];if(t.mergedAttrs=go(t.mergedAttrs,f.hostAttrs),sM(e,t,n,m,f),dM(m,f,r),a!==null&&a.has(f)){let[g,D]=a.get(f);t.directiveToIndex.set(f.type,[m,g+t.directiveStart,D+t.directiveStart])}else(o===null||!o.has(f))&&t.directiveToIndex.set(f.type,m);f.contentQueries!==null&&(t.flags|=4),(f.hostBindings!==null||f.hostAttrs!==null||f.hostVars!==0)&&(t.flags|=64);let h=f.type.prototype;!c&&(h.ngOnChanges||h.ngOnInit||h.ngDoCheck)&&((e.preOrderHooks??=[]).push(t.index),c=!0),!d&&(h.ngOnChanges||h.ngDoCheck)&&((e.preOrderCheckHooks??=[]).push(t.index),d=!0),m++}aM(e,t,o)}function aM(e,n,t){for(let i=n.directiveStart;i<n.directiveEnd;i++){let r=e.data[i];if(t===null||!t.has(r))Uv(0,n,r,i),Uv(1,n,r,i),$v(n,i,!1);else{let o=t.get(r);Hv(0,n,o,i),Hv(1,n,o,i),$v(n,i,!0)}}}function Uv(e,n,t,i){let r=e===0?t.inputs:t.outputs;for(let o in r)if(Object.hasOwn(r,o)){let a;e===0?(a=n.inputs??={},R_(n,o)):a=n.outputs??={},a[o]??=[],a[o].push(i)}}function Hv(e,n,t,i){let r=e===0?t.inputs:t.outputs;for(let o in r)if(Object.hasOwn(r,o)){let a=r[o],s;e===0?(s=n.hostDirectiveInputs??={},R_(n,a)):s=n.hostDirectiveOutputs??={},s[a]??=[],s[a].push(i,o)}}function R_(e,n){n==="class"?e.flags|=8:n==="style"&&(e.flags|=16)}function $v(e,n,t){let{attrs:i,inputs:r,hostDirectiveInputs:o}=e;if(i===null||!t&&r===null||t&&o===null||cp(e)){e.initialInputs??=[],e.initialInputs.push(null);return}let a=null,s=0;for(;s<i.length;){let l=i[s];if(l===0){s+=4;continue}else if(l===5){s+=2;continue}else if(typeof l=="number")break;if(!t&&Object.hasOwn(r,l)){let c=r[l];for(let d of c)if(d===n){a??=[],a.push(l,i[s+1]);break}}else if(t&&Object.hasOwn(o,l)){let c=o[l];for(let d=0;d<c.length;d+=2)if(c[d]===n){a??=[],a.push(c[d+1],i[s+1]);break}}s+=2}e.initialInputs??=[],e.initialInputs.push(a)}function sM(e,n,t,i,r){e.data[i]=r;let o=r.factory||(r.factory=xi(r.type,!0)),a=new _r(o,ti(r),he,null);e.blueprint[i]=a,t[i]=a,lM(e,n,i,o_(e,t,r.hostVars,Dt),r)}function lM(e,n,t,i,r){let o=r.hostBindings;if(o){let a=e.hostBindingOpCodes;a===null&&(a=e.hostBindingOpCodes=[]);let s=~n.index;cM(a)!=s&&a.push(s),a.push(t,i,o)}}function cM(e){let n=e.length;for(;n>0;){let t=e[--n];if(typeof t=="number"&&t<0)return t}return 0}function dM(e,n,t){if(t){if(n.exportAs)for(let i=0;i<n.exportAs.length;i++)t[n.exportAs[i]]=e;ti(n)&&(t[""]=e)}}function uM(e,n,t){e.flags|=1,e.directiveStart=n,e.directiveEnd=n+t,e.providerIndexes=n}function Tp(e,n,t,i,r,o,a,s){let l=n[L],c=l.consts,d=Ut(c,a),m=So(l,e,t,i,d);return o&&A_(l,n,m,Ut(c,s),r),m.mergedAttrs=go(m.mergedAttrs,m.attrs),m.attrs!==null&&Ec(m,m.attrs,!1),m.mergedAttrs!==null&&Ec(m,m.mergedAttrs,!0),l.queries!==null&&l.queries.elementStart(l,m),m}function kp(e,n){ly(e,n),Om(n)&&e.queries.elementEnd(n)}function mM(e,n,t,i,r,o){let a=n.consts,s=Ut(a,r),l=So(n,e,t,i,s);if(l.mergedAttrs=go(l.mergedAttrs,l.attrs),o!=null){let c=Ut(a,o);l.localNames=[];for(let d=0;d<c.length;d+=2)l.localNames.push(c[d],-1)}return l.attrs!==null&&Ec(l,l.attrs,!1),l.mergedAttrs!==null&&Ec(l,l.mergedAttrs,!0),n.queries!==null&&n.queries.elementStart(n,l),l}var Ap="en-US";function fM(){return typeof $localize<"u"&&$localize.locale||Ap}var Bc=new _("",{factory:()=>u(Bc,{optional:!0,skipSelf:!0})||fM()});var O_=typeof ShadowRoot<"u",pM=typeof Document<"u";function hM(e){return Object.keys(e).map(n=>{let[t,i,r]=e[n],o={propName:t,templateName:n,isSignal:(i&Wa.SignalBased)!==0};return r&&(o.transform=r),o})}function gM(e){return Object.keys(e).map(n=>({propName:e[n],templateName:n}))}function bM(e,n,t){let i=n instanceof Ge?n:n?.injector;return i&&e.getStandaloneInjector!==null&&(i=e.getStandaloneInjector(i)||i),i?new wc(t,i):t}function vM(e){let n=e.get(qt,null);if(n===null)throw new E(407,!1);let t=e.get(M_,null),i=e.get(Mn,null),r=e.get(si,null,{optional:!0});return{rendererFactory:n,sanitizer:t,changeDetectionScheduler:i,ngReflect:!1,tracingService:r,locale:e.get(Bc,Ap)}}function yM(e,n,t){let i=F_(e);return zy(n,i,i==="svg"?wi:i==="math"?Gl:t)}function _M(e){if((e&&"localName"in e&&typeof e.localName=="string"?e.localName:e?.tagName)?.toLowerCase()==="script")throw new E(905,!1)}function F_(e){return(e.selectors[0][0]||"div").toLowerCase()}var yo=class{componentDef;ngModule;selector;componentType;ngContentSelectors;isBoundToModule;cachedInputs=null;cachedOutputs=null;get inputs(){return this.cachedInputs??=hM(this.componentDef.inputs),this.cachedInputs}get outputs(){return this.cachedOutputs??=gM(this.componentDef.outputs),this.cachedOutputs}constructor(n,t){this.componentDef=n,this.ngModule=t,this.componentType=n.type,this.selector=UD(n.selectors),this.ngContentSelectors=n.ngContentSelectors??[],this.isBoundToModule=!!t}create(n,t,i,r,o,a,s,l){Te(ye.DynamicComponentStart);let c=N(null);try{let d=this.componentDef,m=bM(d,r||this.ngModule,n),p=vM(m),f=p.tracingService;return f&&f.componentCreate?f.componentCreate(N_(d),()=>this.createComponentRef(p,m,t,i,o,a,s,l)):this.createComponentRef(p,m,t,i,o,a,s,l)}finally{N(c)}}createComponentRef(n,t,i,r,o,a,s,l){let c=this.componentDef,d=xM(r,c,a,o,l),m=n.rendererFactory.createRenderer(null,c),p=r?dI(m,r,c.encapsulation,t):yM(c,m,s??null);_M(p);let f=t.get(Sr,null),h=wM(p,()=>t.get(se,null)??My());f&&f.addHost(h);let g=a?.some(Gv)||o?.some(w=>typeof w!="function"&&w.bindings.some(Gv)),D=vp(null,d,null,512|r_(c),null,null,n,m,t,null,wf(p,t,!0));f&&O_&&h instanceof ShadowRoot&&Yl(D,()=>{f.removeHost(h)}),D[Be]=p,ec(D);let P=null;try{let w=Tp(Be,D,2,"#host",()=>d.directiveRegistry,!0,0);$y(m,p,w),bo(p,D),d_(d,D,w),P=rn(w.index,D),r&&(P[Ii]=wf(p,P[Nn])),(w.flags&64)===64&&u_(d,D,w),tp(d,w,D),kp(d,w),i!==void 0&&CM(w,this.ngContentSelectors,i),D[We]=P[We],Ep(d,D,null)}catch(w){throw P!==null&&_f(P),_f(D),w}finally{Te(ye.DynamicComponentEnd),tc()}return new Dc(this.componentType,D,!!g)}};function xM(e,n,t,i,r){let o=e?["ng-version","22.3.3"]:HD(n.selectors[0]),a=null,s=null,l=0;if(t)for(let m of t)l+=m[Ff].requiredVars,m.create&&(m.targetIdx=0,(a??=[]).push(m)),m.update&&(m.targetIdx=0,(s??=[]).push(m));if(i)for(let m=0;m<i.length;m++){let p=i[m];if(typeof p!="function")for(let f of p.bindings){l+=f[Ff].requiredVars;let h=m+1;f.create&&(f.targetIdx=h,(a??=[]).push(f)),f.update&&(f.targetIdx=h,(s??=[]).push(f))}}let c=[n];if(i)for(let m of i){let p=typeof m=="function"?m:m.type,f=jl(p);c.push(f)}return bp(0,null,SM(a,s),1,l,c,null,null,null,[o],null)}function wM(e,n){let t=e.getRootNode?.();return pM&&t instanceof Document?t.head:t&&O_&&t instanceof ShadowRoot?t:n().head}function SM(e,n){return!e&&!n?null:t=>{if(t&1&&e)for(let i of e)i.create();if(t&2&&n)for(let i of n)i.update()}}function Gv(e){let n=e[Ff].kind;return n==="input"||n==="twoWay"}var Dc=class extends I_{_rootLView;_hasInputBindings;instance;hostView;changeDetectorRef;componentType;location;previousInputValues=null;_tNode;constructor(n,t,i){super(),this._rootLView=t,this._hasInputBindings=i,this._tNode=ql(t[L],Be),this.location=wo(this._tNode,t),this.instance=rn(this._tNode.index,t)[We],this.hostView=this.changeDetectorRef=new Ai(t,void 0),this.componentType=n}setInput(n,t){this._hasInputBindings;let i=this._tNode;if(this.previousInputValues??=new Map,this.previousInputValues.has(n)&&Object.is(this.previousInputValues.get(n),t))return;let r=this._rootLView,o=Cp(i,r[L],r,n,t);this.previousInputValues.set(n,t);let a=rn(i.index,r);Dp(a,1)}get injector(){return new ii(this._tNode,this._rootLView)}destroy(){this.hostView.destroy()}onDestroy(n){this.hostView.onDestroy(n)}};function CM(e,n,t){let i=e.projection=[];for(let r=0;r<n.length;r++){let o=t[r];i.push(o!=null&&o.length?Array.from(o):null)}}var Ft=(()=>{class e{static __NG_ELEMENT_ID__=EM}return e})();function EM(){let e=st();return P_(e,B())}var Pf=class e extends Ft{_lContainer;_hostTNode;_hostLView;constructor(n,t,i){super(),this._lContainer=n,this._hostTNode=t,this._hostLView=i}get element(){return wo(this._hostTNode,this._hostLView)}get injector(){return new ii(this._hostTNode,this._hostLView)}get parentInjector(){let n=Xf(this._hostTNode,this._hostLView);if(uy(n)){let t=gc(n,this._hostLView),i=hc(n),r=t[L].data[i+8];return new ii(r,t)}else return new ii(null,this._hostLView)}clear(){for(;this.length>0;)this.remove(this.length-1)}get(n){let t=qv(this._lContainer);return t!==null&&t[n]||null}get length(){return this._lContainer.length-Ke}createEmbeddedView(n,t,i){let r,o,a;typeof i=="number"?r=i:i!=null&&(r=i.index,o=i.injector,a=i.onError);let s=xc(this._lContainer,n.ssrId),l=n.createEmbeddedViewImpl(t||{},o,s);return a&&(l._lView[so]=a),this.insertImpl(l,r,vo(this._hostTNode,s)),l}createComponent(n,t,i,r,o,a,s){let l,c,d=t||{};l=d.index,i=d.injector,r=d.projectableNodes,o=d.environmentInjector||d.ngModuleRef,a=d.directives,s=d.bindings,c=d.onError;let m=new yo(Si(n)),p=i||this.parentInjector;if(!o&&m.ngModule==null){let w=this.parentInjector.get(Ge,null);w&&(o=w)}let f=Si(m.componentType??{}),h=xc(this._lContainer,f?.id??null),g=h?.firstChild??null,D=m.create(p,r,g,o,a,s,this._getHostElementNamespace());return c&&(D.hostView._lView[so]=c),this.insertImpl(D.hostView,l,vo(this._hostTNode,h)),D}_getHostElementNamespace(){let n=L_(this._lContainer);if(!n||n.namespaceURI==null)return null;let t=Fy[n.namespaceURI]??null;return t===wi&&n.tagName?.toLowerCase()==="foreignobject"?null:t}insert(n,t){return this.insertImpl(n,t,!0)}insertImpl(n,t,i){let r=n._lView;if(Ub(r)){let s=this.indexOf(n);if(s!==-1)this.detach(s);else{let l=r[qe],c=new e(l,l[at],l[qe]);c.detach(c.indexOf(n))}}let o=this._adjustIndex(t),a=this._lContainer;return Za(a,r,o,i),n.attachToViewContainerRef(),Em(cf(a),o,n),n}move(n,t){return this.insert(n,t)}indexOf(n){let t=qv(this._lContainer);return t!==null?t.indexOf(n):-1}remove(n){let t=this._adjustIndex(n,-1),i=Ba(this._lContainer,t);i&&(Sa(cf(this._lContainer),t),Lc(i[L],i))}detach(n){let t=this._adjustIndex(n,-1),i=Ba(this._lContainer,t);return i&&Sa(cf(this._lContainer),t)!=null?new Ai(i):null}_adjustIndex(n,t=0){return n??this.length+t}};function qv(e){return e[Da]}function cf(e){return e[Da]||(e[Da]=[])}function P_(e,n){let t,i=n[e.index];return nn(i)?t=i:(t=w_(i,n,null,e),n[e.index]=t,yp(n,t)),IM(t,n,e,i),new Pf(t,e,n)}function DM(e,n){let t=e[Re],i=t.createComment(""),r=Rt(n,e),o=t.parentNode(r);return yr(t,o,i,t.nextSibling(r),!1),i}function L_(e){let n=e[qe],t=n[Re].parentNode(e[Ni]);if(t)return t;let i=e[at].parent;for(;i!==null&&!(i.type&2);)i=i.parent;if(i!==null)return Rt(i,n);let r=n[Xn];return r===null?null:L_(r)}var IM=TM,MM=()=>!1;function NM(e,n,t){return MM(e,n,t)}function TM(e,n,t,i){if(e[Ni])return;let r;t.type&8?r=pt(i):r=DM(n,t),e[Ni]=r}var Lf=class e{queryList;matches=null;constructor(n){this.queryList=n}clone(){return new e(this.queryList)}setDirty(){this.queryList.setDirty()}},jf=class e{queries;constructor(n=[]){this.queries=n}createEmbeddedView(n){let t=n.queries;if(t!==null){let i=n.contentQueries!==null?n.contentQueries[0]:t.length,r=[];for(let o=0;o<i;o++){let a=t.getByIndex(o),s=this.queries[a.indexInDeclarationView];r.push(s.clone())}return new e(r)}return null}insertView(n){this.dirtyQueriesWithMatches(n)}detachView(n){this.dirtyQueriesWithMatches(n)}finishViewCreation(n){this.dirtyQueriesWithMatches(n)}dirtyQueriesWithMatches(n){for(let t=0;t<this.queries.length;t++)Op(n,t).matches!==null&&this.queries[t].setDirty()}},Ic=class{flags;read;predicate;constructor(n,t,i=null){this.flags=t,this.read=i,typeof n=="string"?this.predicate=FM(n):this.predicate=n}},Vf=class e{queries;constructor(n=[]){this.queries=n}elementStart(n,t){for(let i=0;i<this.queries.length;i++)this.queries[i].elementStart(n,t)}elementEnd(n){for(let t=0;t<this.queries.length;t++)this.queries[t].elementEnd(n)}embeddedTView(n){let t=null;for(let i=0;i<this.length;i++){let r=t!==null?t.length:0,o=this.getByIndex(i).embeddedTView(n,r);o&&(o.indexInDeclarationView=i,t!==null?t.push(o):t=[o])}return t!==null?new e(t):null}template(n,t){for(let i=0;i<this.queries.length;i++)this.queries[i].template(n,t)}getByIndex(n){return this.queries[n]}get length(){return this.queries.length}track(n){this.queries.push(n)}},Bf=class e{metadata;matches=null;indexInDeclarationView=-1;crossesNgTemplate=!1;_declarationNodeIndex;_appliesToNextNode=!0;constructor(n,t=-1){this.metadata=n,this._declarationNodeIndex=t}elementStart(n,t){this.isApplyingToNode(t)&&this.matchTNode(n,t)}elementEnd(n){this._declarationNodeIndex===n.index&&(this._appliesToNextNode=!1)}template(n,t){this.elementStart(n,t)}embeddedTView(n,t){return this.isApplyingToNode(n)?(this.crossesNgTemplate=!0,this.addMatch(-n.index,t),new e(this.metadata)):null}isApplyingToNode(n){if(this._appliesToNextNode&&(this.metadata.flags&1)!==1){let t=this._declarationNodeIndex,i=n.parent;for(;i!==null&&i.type&8&&i.index!==t;)i=i.parent;return t===(i!==null?i.index:-1)}return this._appliesToNextNode}matchTNode(n,t){let i=this.metadata.predicate;if(Array.isArray(i))for(let r=0;r<i.length;r++){let o=i[r];this.matchTNodeWithReadOption(n,t,kM(t,o)),this.matchTNodeWithReadOption(n,t,mc(t,n,o,!1,!1))}else i===Et?t.type&4&&this.matchTNodeWithReadOption(n,t,-1):this.matchTNodeWithReadOption(n,t,mc(t,n,i,!1,!1))}matchTNodeWithReadOption(n,t,i){if(i!==null){let r=this.metadata.read;if(r!==null)if(r===W||r===Ft||r===ke||r===Et&&t.type&4)this.addMatch(t.index,-2);else{let o=mc(t,n,r,!1,!1);o!==null&&this.addMatch(t.index,o)}else this.addMatch(t.index,i)}}addMatch(n,t){this.matches===null?this.matches=[n,t]:this.matches.push(n,t)}};function kM(e,n){let t=e.localNames;if(t!==null){for(let i=0;i<t.length;i+=2)if(t[i]===n)return t[i+1]}return null}function AM(e,n){return e.type&11?wo(e,n):e.type&4?Vc(e,n):null}function RM(e,n,t,i){return t===-1?AM(n,e):t===-2?OM(e,n,i):ja(e,e[L],t,n)}function OM(e,n,t){if(t===W)return wo(n,e);if(t===Et)return Vc(n,e);if(t===Ft)return P_(n,e);if(t===ke)return new ii(n,e)}function j_(e,n,t,i){let r=n[Tn].queries[i];if(r.matches===null){let o=e.data,a=t.matches,s=[];for(let l=0;a!==null&&l<a.length;l+=2){let c=a[l];if(c<0)s.push(null);else{let d=o[c];s.push(RM(n,d,a[l+1],t.metadata.read))}}r.matches=s}return r.matches}function zf(e,n,t,i){let r=e.queries.getByIndex(t),o=r.matches;if(o!==null){let a=j_(e,n,r,t);for(let s=0;s<o.length;s+=2){let l=o[s];if(l>0)i.push(a[s/2]);else{let c=o[s+1],d=n[-l];for(let m=Ke;m<d.length;m++){let p=d[m];p[Xn]===p[qe]&&zf(p[L],p,c,i)}if(d[fr]!==null){let m=d[fr];for(let p=0;p<m.length;p++){let f=m[p];zf(f[L],f,c,i)}}}}}return i}function Rp(e,n){return e[Tn].queries[n].queryList}function V_(e,n,t){let i=new Ot((t&4)===4);return Gb(e,n,i,i.destroy),(n[Tn]??=new jf).queries.push(new Lf(i))-1}function B_(e,n,t){let i=Le();return i.firstCreatePass&&(U_(i,new Ic(e,n,t),-1),(n&2)===2&&(i.staticViewQueries=!0)),V_(i,B(),n)}function z_(e,n,t,i){let r=Le();if(r.firstCreatePass){let o=st();U_(r,new Ic(n,t,i),o.index),PM(r,e),(t&2)===2&&(r.staticContentQueries=!0)}return V_(r,B(),t)}function FM(e){return e.split(",").map(n=>n.trim())}function U_(e,n,t){e.queries===null&&(e.queries=new Vf),e.queries.track(new Bf(n,t))}function PM(e,n){let t=e.contentQueries||(e.contentQueries=[]),i=t.length?t[t.length-1]:-1;n!==i&&t.push(e.queries.length-1,n)}function Op(e,n){return e.queries.getByIndex(n)}function H_(e,n){let t=e[L],i=Op(t,n);return i.crossesNgTemplate?zf(t,e,n,[]):j_(t,e,i,n)}function $_(e,n,t){let i,r=oa(()=>{i._dirtyCounter();let o=LM(i,e);if(n&&o===void 0)throw new E(-951,!1);return o});return i=r[Ze],i._dirtyCounter=A(0),i._flatValue=void 0,r}function Fp(e){return $_(!0,!1,e)}function Pp(e){return $_(!0,!0,e)}function G_(e,n){let t=e[Ze];t._lView=B(),t._queryIndex=n,t._queryList=Rp(t._lView,n),t._queryList.onDirty(()=>t._dirtyCounter.update(i=>i+1))}function LM(e,n){let t=e._lView,i=e._queryIndex;if(t===void 0||i===void 0||t[G]&4)return n?void 0:gt;let r=Rp(t,i),o=H_(t,i);return r.reset(o,_y),n?r.first:r._changesDetected||e._flatValue===void 0?e._flatValue=r.toArray():e._flatValue}function On(e){return!!e&&typeof e.then=="function"}function zc(e){return!!e&&typeof e.subscribe=="function"}var Rn=class{},Uc=class{};var Mc=class extends Rn{ngModuleType;_parent;_bootstrapComponents=[];_r3Injector;instance;destroyCbs=[];constructor(n,t,i,r=!0){super(),this.ngModuleType=n,this._parent=t;let o=Cb(n);this._bootstrapComponents=kD(o.bootstrap),this._r3Injector=Jm(n,t,[{provide:Rn,useValue:this},...i],ya(n),new Set(["environment"])),r&&this.resolveInjectorInitializers()}resolveInjectorInitializers(){this._r3Injector.resolveInjectorInitializers(),this.instance=this._r3Injector.get(this.ngModuleType)}get injector(){return this._r3Injector}destroy(){let n=this._r3Injector;!n.destroyed&&n.destroy(),this.destroyCbs.forEach(t=>t()),this.destroyCbs=null}onDestroy(n){this.destroyCbs.push(n)}},Nc=class extends Uc{moduleType;constructor(n){super(),this.moduleType=n}create(n){return new Mc(this.moduleType,n,[])}};var za=class extends Rn{injector;instance=null;constructor(n){super();let t=new cr([...n.providers,{provide:Rn,useValue:this}],n.parent||ro(),n.debugName,new Set(["environment"]));this.injector=t,n.runEnvironmentInitializers&&t.resolveInjectorInitializers()}destroy(){this.injector.destroy()}onDestroy(n){this.injector.onDestroy(n)}};function Qa(e,n,t=null){return new za({providers:e,parent:n,debugName:t,runEnvironmentInitializers:!0}).injector}var jM=(()=>{class e{_injector;cachedInjectors=new Map;constructor(t){this._injector=t}getOrCreateStandaloneInjector(t){if(!t.standalone)return null;if(!this.cachedInjectors.has(t)){let i=Mm(!1,t.type),r=i.length>0?Qa([i],this._injector,""):null;this.cachedInjectors.set(t,r)}return this.cachedInjectors.get(t)}ngOnDestroy(){try{for(let t of this.cachedInjectors.values())t!==null&&t.destroy()}finally{this.cachedInjectors.clear()}}static \u0275prov=oe({token:e,providedIn:"environment",factory:()=>new e(F(Ge))})}return e})();function j(e){return Ha(()=>{let n=q_(e),t=$(v({},n),{decls:e.decls,vars:e.vars,template:e.template,consts:e.consts||null,ngContentSelectors:e.ngContentSelectors,onPush:e.changeDetection!==Jf.Eager,directiveDefs:null,pipeDefs:null,dependencies:n.standalone&&e.dependencies||null,getStandaloneInjector:n.standalone?r=>r.get(jM).getOrCreateStandaloneInjector(t):null,getExternalStyles:null,data:e.data||{},encapsulation:e.encapsulation||xn.Emulated,styles:e.styles||gt,_:null,schemas:e.schemas||null,tView:null,id:""});n.standalone&&Ri("NgStandalone"),W_(t);let i=e.dependencies;return t.directiveDefs=Wv(i,VM),t.pipeDefs=Wv(i,Eb),t.id=UM(t),t})}function VM(e){return Si(e)||jl(e)}function ge(e){return Ha(()=>({type:e.type,bootstrap:e.bootstrap||gt,declarations:e.declarations||gt,imports:e.imports||gt,exports:e.exports||gt,transitiveCompileScopes:null,schemas:e.schemas||null,id:e.id||null}))}function BM(e,n){if(e==null)return Ei;let t={};for(let i in e)if(Object.hasOwn(e,i)){let r=e[i],o,a,s,l;Array.isArray(r)?(s=r[0],o=r[1],a=r[2]??o,l=r[3]||null):(o=r,a=r,s=Wa.None,l=null),t[o]=[i,s,l],n[o]=a}return t}function zM(e){if(e==null)return Ei;let n={};for(let t in e)Object.hasOwn(e,t)&&(n[e[t]]=t);return n}function M(e){return Ha(()=>{let n=q_(e);return W_(n),n})}function Xa(e){return{type:e.type,name:e.name,factory:null,pure:e.pure!==!1,standalone:e.standalone??!0,onDestroy:e.type.prototype.ngOnDestroy||null}}function q_(e){let n={};return{type:e.type,providersResolver:null,viewProvidersResolver:null,factory:null,hostBindings:e.hostBindings||null,hostVars:e.hostVars||0,hostAttrs:e.hostAttrs||null,contentQueries:e.contentQueries||null,declaredInputs:n,inputConfig:e.inputs||Ei,exportAs:e.exportAs||null,standalone:e.standalone??!0,selectors:e.selectors||gt,viewQuery:e.viewQuery||null,features:e.features||null,setInput:null,resolveHostDirectives:null,hostDirectives:null,controlDef:null,signalFormsInputPresence:null,inputs:BM(e.inputs,n),outputs:zM(e.outputs),debugInfo:null}}function W_(e){e.features?.forEach(n=>n(e))}function Wv(e,n){return e?()=>{let t=typeof e=="function"?e():e,i=[];for(let r of t){let o=n(r);o!==null&&i.push(o)}return i}:null}function UM(e){let n=0,t=typeof e.consts=="function"?"":e.consts,i=[e.selectors,e.ngContentSelectors,e.hostVars,e.hostAttrs,t,e.vars,e.decls,e.encapsulation,e.standalone,e.exportAs,JSON.stringify(e.inputs),JSON.stringify(e.outputs),Object.getOwnPropertyNames(e.type.prototype),!!e.contentQueries,!!e.viewQuery];for(let o of i.join("|"))n=Math.imul(31,n)+o.charCodeAt(0)<<0;return n+=2147483648,"c"+n}var K_=new _("");var Lp=(()=>{class e{resolve;reject;initialized=!1;done=!1;donePromise=new Promise((t,i)=>{this.resolve=t,this.reject=i});appInits=u(K_,{optional:!0})??[];injector=u(ke);destroyRef=u(Xe);constructor(){}runInitializers(){if(this.initialized)return;let t=[];for(let r of this.appInits){if(this.destroyRef.destroyed)break;let o=it(this.injector,r);if(On(o))t.push(o);else if(zc(o)){let a=new Promise((s,l)=>{let c=!1,d,m=()=>{c=!0,d?.(),d=void 0},p=o.subscribe({complete:()=>{m(),s()},error:f=>{m(),l(f)}});c||(this.destroyRef.destroyed?(p?.unsubscribe?.(),m(),s()):d=this.destroyRef.onDestroy(()=>{p?.unsubscribe?.(),m(),s()}))});t.push(a)}}let i=()=>{this.done=!0,this.resolve()};if(this.destroyRef.destroyed)t.length>0&&Promise.all(t).catch(()=>{}),this.resolve();else if(t.length===0)i();else{let r=this.destroyRef.onDestroy(()=>{this.resolve()});Promise.all(t).then(()=>{r(),this.destroyRef.destroyed||i()}).catch(o=>{r(),this.destroyRef.destroyed||this.reject(o)})}this.initialized=!0}static \u0275fac=function(i){return new(i||e)};static \u0275prov=T({token:e,factory:e.\u0275fac})}return e})();function jp(e){return n=>{n.controlDef={create:(t,i)=>{t?.\u0275ngControlCreate(i)},update:(t,i)=>{t?.\u0275ngControlUpdate?.(i)},passThroughInput:e}}}function HM(e){return Object.getPrototypeOf(e.prototype).constructor}function _e(e){let n=HM(e.type),t=!0,i=[e];for(;n&&n!==Function.prototype&&n!==Object.prototype;){let r,o=Object.hasOwn(n,xa)?n[xa]:void 0,a=Object.hasOwn(n,wa)?n[wa]:void 0;if(ti(e))r=o??a;else{if(o&&e.selectors&&e.selectors.length>0)throw new E(903,!1);r=o??a}if(r){if(t){i.push(r);let l=e;l.inputs=df(e.inputs),l.declaredInputs=df(e.declaredInputs),l.outputs=df(e.outputs);let c=r.hostBindings;c&&KM(e,c);let d=r.viewQuery,m=r.contentQueries;d&&qM(e,d),m&&WM(e,m),$M(e,r),Sb(e.outputs,r.outputs);let p=r.data?.animation;if(p){let f=e.data??={};f.animation=(f.animation||[]).concat(p)}}let s=r.features;if(s)for(let l=0;l<s.length;l++){let c=s[l];c&&c.ngInherit&&c(e),c===_e&&(t=!1)}}n=Object.getPrototypeOf(n)}GM(i)}function $M(e,n){for(let t in n.inputs){if(!Object.hasOwn(n.inputs,t)||Object.hasOwn(e.inputs,t))continue;let i=n.inputs[t];i!==void 0&&(e.inputs[t]=i,e.declaredInputs[t]=n.declaredInputs[t])}}function GM(e){let n=0,t=null;for(let i=e.length-1;i>=0;i--){let r=e[i];r.hostVars=n+=r.hostVars,r.hostAttrs=go(r.hostAttrs,t=go(t,r.hostAttrs))}}function df(e){return e===Ei?{}:e===gt?[]:e}function qM(e,n){let t=e.viewQuery;t?e.viewQuery=(i,r)=>{n(i,r),t(i,r)}:e.viewQuery=n}function WM(e,n){let t=e.contentQueries;t?e.contentQueries=(i,r,o)=>{n(i,r,o),t(i,r,o)}:e.contentQueries=n}function KM(e,n){let t=e.hostBindings;t?e.hostBindings=(i,r)=>{n(i,r),t(i,r)}:e.hostBindings=n}function Y_(e,n,t,i,r,o,a,s){if(t.firstCreatePass){e.mergedAttrs=go(e.mergedAttrs,e.attrs);let d=e.tView=bp(2,e,r,o,a,t.directiveRegistry,t.pipeRegistry,null,t.schemas,t.consts,null);t.queries!==null&&(t.queries.template(t,e),d.queries=t.queries.embeddedTView(e))}s&&(e.flags|=s),uo(e,!1);let l=ZM(t,n,e,i);nc()&&hp(t,n,l,e),bo(l,n);let c=w_(l,n,l,e);n[i+Be]=c,yp(n,c),NM(c,e,n)}function YM(e,n,t,i,r,o,a,s,l,c,d){let m=t+Be,p;return n.firstCreatePass?(p=So(n,m,4,a||null,s||null),Zl()&&A_(n,e,p,Ut(n.consts,c),xp),ly(n,p)):p=n.data[m],Y_(p,e,n,t,i,r,o,l),lo(p)&&_p(n,e,p),c!=null&&Ka(e,p,d),p}function _o(e,n,t,i,r,o,a,s,l,c,d){let m=t+Be,p;if(n.firstCreatePass){if(p=So(n,m,4,a||null,s||null),c!=null){let f=Ut(n.consts,c);p.localNames=[];for(let h=0;h<f.length;h+=2)p.localNames.push(f[h],-1)}}else p=n.data[m];return Y_(p,e,n,t,i,r,o,l),c!=null&&Ka(e,p,d),p}function It(e,n,t,i,r,o,a,s){let l=B(),c=Le(),d=Ut(c.consts,o);return YM(l,c,e,n,t,i,r,d,void 0,a,s),It}function Hc(e,n,t,i,r,o,a,s){let l=B(),c=Le(),d=Ut(c.consts,o);return _o(l,c,e,n,t,i,r,d,void 0,a,s),Hc}var ZM=QM;function QM(e,n,t,i){return ka(!0),n[Re].createComment("")}var $c=(()=>{class e{log(t){console.log(t)}warn(t){console.warn(t)}static \u0275fac=function(i){return new(i||e)};static \u0275prov=oe({token:e,factory:e.\u0275fac,providedIn:"platform"})}return e})();var Vp=new _("");var Ja=new _("");function Z_(){Lu(e=>{let n="";throw new E(-600,n)})}var XM=10;var Fn=(()=>{class e{_runningTick=!1;_destroyed=!1;_destroyListeners=[];_views=[];internalErrorHandler=u(Ht);afterRenderManager=u(mp);zonelessEnabled=u(Ra);rootEffectScheduler=u(oc);dirtyFlags=0;tracingSnapshot=null;allTestViews=new Set;autoDetectTestViews=new Set;includeAllTestViews=!1;afterTick=new k;get allViews(){return[...(this.includeAllTestViews?this.allTestViews:this.autoDetectTestViews).keys(),...this._views]}get destroyed(){return this._destroyed}componentTypes=[];components=[];internalPendingTask=u(ni);get isStable(){return this.internalPendingTask.hasPendingTasksObservable.pipe(z(t=>!t))}constructor(){u(si,{optional:!0})}whenStable(){let t;return new Promise(i=>{t=this.isStable.subscribe({next:r=>{r&&i()}})}).finally(()=>{t.unsubscribe()})}_injector=u(Ge);_rendererFactory=null;get injector(){return this._injector}bootstrap(t,i){return this.bootstrapImpl(t,i)}bootstrapImpl(t,i,r=ke.NULL){return this._injector.get(q).run(()=>{if(Te(ye.BootstrapComponentStart),!this._injector.get(Lp).done){let P="";throw new E(405,P)}let s=Si(t),l=this._injector.get(Rn),c=new yo(s,l);this.componentTypes.push(t);let{hostElement:d,directives:m,bindings:p}=JM(i),f=d||c.selector,h=c.create(r,[],f,l.injector,m,p),g=h.location.nativeElement,D=h.injector.get(Vp,null);return D?.registerApplication(g),h.onDestroy(()=>{this.detachView(h.hostView),La(this.components,h),D?.unregisterApplication(g)}),this._loadComponent(h),Te(ye.BootstrapComponentEnd,h),h})}tick(){this.zonelessEnabled||(this.dirtyFlags|=1),this._tick()}_tick(){Te(ye.ChangeDetectionStart),this.tracingSnapshot!==null?this.tracingSnapshot.run(Pc.CHANGE_DETECTION,this.tickImpl):this.tickImpl()}tickImpl=()=>{if(this._runningTick)throw Te(ye.ChangeDetectionEnd),new E(101,!1);let t=N(null);try{this._runningTick=!0,this.synchronize()}finally{this._runningTick=!1,this.tracingSnapshot?.dispose(),this.tracingSnapshot=null,N(t),this.afterTick.next(),Te(ye.ChangeDetectionEnd)}};synchronize(){this._rendererFactory===null&&!this._injector.destroyed&&(this._rendererFactory=this._injector.get(qt,null,{optional:!0}));let t=0;for(;this.dirtyFlags!==0&&t++<XM;){Te(ye.ChangeDetectionSyncStart);try{this.synchronizeOnce()}finally{Te(ye.ChangeDetectionSyncEnd)}}}synchronizeOnce(){this.dirtyFlags&16&&(this.dirtyFlags&=-17,this.rootEffectScheduler.flush());let t=!1;if(this.dirtyFlags&7){let i=!!(this.dirtyFlags&1);this.dirtyFlags&=-8,this.dirtyFlags|=8;for(let{_lView:r}of this.allViews){if(!i&&!Ia(r))continue;let o=i&&!this.zonelessEnabled?0:1;b_(r,o),t=!0}if(this.dirtyFlags&=-5,this.syncDirtyFlagsWithViews(),this.dirtyFlags&23)return}t||(this._rendererFactory?.begin?.(),this._rendererFactory?.end?.()),this.dirtyFlags&8&&(this.dirtyFlags&=-9,this.afterRenderManager.execute()),this.syncDirtyFlagsWithViews()}syncDirtyFlagsWithViews(){if(this.allViews.some(({_lView:t})=>Ia(t))){this.dirtyFlags|=2;return}else this.dirtyFlags&=-8}attachView(t){let i=t;this._views.push(i),i.attachToAppRef(this)}detachView(t){let i=t;La(this._views,i),i.detachFromAppRef()}_loadComponent(t){this.attachView(t.hostView);try{this.tick()}catch(r){this.internalErrorHandler(r)}this.components.push(t),this._injector.get(Ja,[]).forEach(r=>r(t))}ngOnDestroy(){if(!this._destroyed)try{this._destroyListeners.forEach(t=>t()),this._views.slice().forEach(t=>t.destroy())}finally{this._destroyed=!0,this._views=[],this._destroyListeners=[],this.tracingSnapshot?.dispose(),this.tracingSnapshot=null}}onDestroy(t){return this._destroyListeners.push(t),()=>La(this._destroyListeners,t)}destroy(){if(this._destroyed)throw new E(406,!1);let t=this._injector;t.destroy&&!t.destroyed&&t.destroy()}get viewCount(){return this._views.length}static \u0275fac=function(i){return new(i||e)};static \u0275prov=T({token:e,factory:e.\u0275fac})}return e})();function JM(e){return e===void 0||typeof e=="string"||e instanceof Element?{hostElement:e}:e}function La(e,n){let t=e.indexOf(n);t>-1&&e.splice(t,1)}function Ee(e,n,t,i){let r=B(),o=gr();if(an(r,o,n)){let a=Le(),s=mo();bI(s,r,e,n,t,i)}return Ee}var Uf=class{destroy(n){}updateValue(n,t){}swap(n,t){let i=Math.min(n,t),r=Math.max(n,t),o=this.detach(r);if(r-i>1){let a=this.detach(i);this.attach(i,o),this.attach(r,a)}else this.attach(i,o)}move(n,t){this.attach(t,this.detach(n))}};function uf(e,n,t,i,r){return e===t&&Object.is(n,i)?1:Object.is(r(e,n),r(t,i))?-1:0}function eN(e,n,t,i){let r,o,a=0,s=e.length-1,l=void 0;if(Array.isArray(n)){N(i);let c=n.length-1;for(N(null);a<=s&&a<=c;){let d=e.at(a),m=n[a],p=uf(a,d,a,m,t);if(p!==0){p<0&&e.updateValue(a,m),a++;continue}let f=e.at(s),h=n[c],g=uf(s,f,c,h,t);if(g!==0){g<0&&e.updateValue(s,h),s--,c--;continue}let D=t(a,d),P=t(s,f),w=t(a,m);if(Object.is(w,P)){let R=t(c,h);Object.is(R,D)?(e.swap(a,s),e.updateValue(s,h),c--,s--):e.move(s,a),e.updateValue(a,m),a++;continue}if(r??=new Tc,o??=Yv(e,a,s,t),Hf(e,r,a,w))e.updateValue(a,m),a++,s++;else if(o.has(w))r.set(D,e.detach(a)),s--;else{let R=e.create(a,n[a]);e.attach(a,R),a++,s++}}for(;a<=c;)Kv(e,r,t,a,n[a]),a++}else if(n!=null){N(i);let c=n[Symbol.iterator],d=typeof c=="function"?c.call(n):null;if(N(null),d===null)throw new E(-957,!1);let m=d.next();for(;!m.done&&a<=s;){let p=e.at(a),f=m.value,h=uf(a,p,a,f,t);if(h!==0)h<0&&e.updateValue(a,f),a++,m=d.next();else{r??=new Tc,o??=Yv(e,a,s,t);let g=t(a,f);if(Hf(e,r,a,g))e.updateValue(a,f),a++,s++,m=d.next();else if(!o.has(g))e.attach(a,e.create(a,f)),a++,s++,m=d.next();else{let D=t(a,p);r.set(D,e.detach(a)),s--}}}for(;!m.done;)Kv(e,r,t,e.length,m.value),m=d.next()}for(;a<=s;)e.destroy(e.detach(s--));r?.forEach(c=>{e.destroy(c)})}function Hf(e,n,t,i){return n!==void 0&&n.has(i)?(e.attach(t,n.get(i)),n.delete(i),!0):!1}function Kv(e,n,t,i,r){if(Hf(e,n,i,t(i,r)))e.updateValue(i,r);else{let o=e.create(i,r);e.attach(i,o)}}function Yv(e,n,t,i){let r=new Set;for(let o=n;o<=t;o++)r.add(i(o,e.at(o)));return r}var Tc=class{kvMap=new Map;_vMap=void 0;has(n){return this.kvMap.has(n)}delete(n){if(!this.has(n))return!1;let t=this.kvMap.get(n);return this._vMap!==void 0&&this._vMap.has(t)?(this.kvMap.set(n,this._vMap.get(t)),this._vMap.delete(t)):this.kvMap.delete(n),!0}get(n){return this.kvMap.get(n)}set(n,t){if(this.kvMap.has(n)){let i=this.kvMap.get(n);this._vMap===void 0&&(this._vMap=new Map);let r=this._vMap;for(;r.has(i);)i=r.get(i);r.set(i,t)}else this.kvMap.set(n,t)}forEach(n){for(let[t,i]of this.kvMap)if(n(i,t),this._vMap!==void 0){let r=this._vMap;for(;r.has(i);)i=r.get(i),n(i,t)}}};function de(e,n,t,i,r,o,a,s){Ri("NgControlFlow");let l=B(),c=Le(),d=Ut(c.consts,o);return _o(l,c,e,n,t,i,r,d,256,a,s),Bp}function Bp(e,n,t,i,r,o,a,s){return Ri("NgControlFlow"),tN(e,n,t,i,r,o,a,s),Bp}function tN(e,n,t,i,r,o,a,s){let l=B(),c=Le(),d=Ut(c.consts,o);_o(l,c,e,n,t,i,r,d,512,a,s)}function ue(e,n){Ri("NgControlFlow");let t=B(),i=gr(),r=t[i]!==Dt?t[i]:-1,o=r!==-1?kc(t,Be+r):void 0,a=0;if(an(t,i,e)){let s=N(null);try{if(o!==void 0&&C_(o,a),e!==-1){let l=Be+e,c=kc(t,l),d=Wf(t[L],l),m=D_(c,d,t),p=Ya(t,d,n,{dehydratedView:m});Za(c,p,a,vo(d,m))}}finally{N(s)}}else if(o!==void 0){let s=S_(o,a);s!==void 0&&(s[We]=n)}}var $f=class{lContainer;$implicit;$index;constructor(n,t,i){this.lContainer=n,this.$implicit=t,this.$index=i}get $count(){return this.lContainer.length-Ke}};function Gc(e){return e}function es(e,n){return n}var Gf=class{hasEmptyBlock;trackByFn;liveCollection;constructor(n,t,i){this.hasEmptyBlock=n,this.trackByFn=t,this.liveCollection=i}};function Oi(e,n,t,i,r,o,a,s,l,c,d,m,p){Ri("NgControlFlow");let f=B(),h=Le(),g=l!==void 0,D=B(),P=s?a.bind(D[ft][We]):a,w=new Gf(g,P);D[Be+e]=w,_o(f,h,e+1,n,t,i,r,Ut(h.consts,o),256),g&&_o(f,h,e+2,l,c,d,m,Ut(h.consts,p),512)}var qf=class extends Uf{lContainer;hostLView;templateTNode;operationsCounter=void 0;needsIndexUpdate=!1;constructor(n,t,i){super(),this.lContainer=n,this.hostLView=t,this.templateTNode=i}get length(){return this.lContainer.length-Ke}at(n){return this.getLView(n)[We].$implicit}attach(n,t){let i=t[Ii];this.needsIndexUpdate||=n!==this.length,Za(this.lContainer,t,n,vo(this.templateTNode,i)),nN(this.lContainer,n)}detach(n){return this.needsIndexUpdate||=n!==this.length-1,iN(this.lContainer,n),rN(this.lContainer,n)}create(n,t){let i=xc(this.lContainer,this.templateTNode.tView.ssrId);return Ya(this.hostLView,this.templateTNode,new $f(this.lContainer,t,n),{dehydratedView:i})}destroy(n){Lc(n[L],n)}updateValue(n,t){this.getLView(n)[We].$implicit=t}reset(){this.needsIndexUpdate=!1}updateIndexes(){if(this.needsIndexUpdate)for(let n=0;n<this.length;n++)this.getLView(n)[We].$index=n}getLView(n){return oN(this.lContainer,n)}};function Fi(e){let n=N(null),t=vn();try{let i=B(),r=i[L],o=i[t],a=t+1,s=kc(i,a);if(o.liveCollection===void 0){let c=Wf(r,a);o.liveCollection=new qf(s,i,c)}else o.liveCollection.reset();let l=o.liveCollection;if(eN(l,e,o.trackByFn,n),l.updateIndexes(),o.hasEmptyBlock){let c=gr(),d=l.length===0;if(an(i,c,d)){let m=t+2,p=kc(i,m);if(d){let f=Wf(r,m),h=D_(p,f,i),g=Ya(i,f,void 0,{dehydratedView:h});Za(p,g,0,vo(f,h))}else r.firstUpdatePass&&zI(p),C_(p,0)}}}finally{N(n)}}function kc(e,n){return e[n]}function nN(e,n){if(e.length<=Ke)return;let t=Ke+n,i=e[t];i&&KD(i)}function iN(e,n){if(e.length<=Ke)return;let t=Ke+n,i=e[t];i&&WD(i)}function rN(e,n){return Ba(e,n)}function oN(e,n){return S_(e,n)}function Wf(e,n){return ql(e,n)}function K(e,n,t){let i=B(),r=gr();if(an(i,r,n)){let o=Le(),a=mo();pI(a,i,e,n,i[Re],t)}return K}function Kf(e,n,t,i,r){Cp(n,e,t,r?"class":"style",i)}function b(e,n,t,i){let r=B(),o=r[L],a=e+Be,s=o.firstCreatePass?Tp(a,r,2,n,xp,Zl(),t,i):o.data[a];if(ei(s)){let l=r[bn].tracingService;if(l&&l.componentCreate){let c=o.data[s.directiveStart+s.componentOffset];return l.componentCreate(N_(c),()=>(Zv(e,n,r,s,i),b))}}return Zv(e,n,r,s,i),b}function Zv(e,n,t,i,r){if(wp(i,t,e,n,Q_),lo(i)){let o=t[L];_p(o,t,i),tp(o,i,t)}r!=null&&Ka(t,i)}function y(){let e=Le(),n=st(),t=Sp(n);return e.firstCreatePass&&kp(e,t),$m(t)&&Gm(),Um(),t.classesWithoutHost!=null&&TE(t)&&Kf(e,t,B(),t.classesWithoutHost,!0),t.stylesWithoutHost!=null&&kE(t)&&Kf(e,t,B(),t.stylesWithoutHost,!1),y}function He(e,n,t,i){return b(e,n,t,i),y(),He}function xe(e,n,t,i){let r=B(),o=r[L],a=e+Be,s=o.firstCreatePass?mM(a,o,2,n,t,i):o.data[a];return wp(s,r,e,n,Q_),i!=null&&Ka(r,s),xe}function Ce(){let e=st(),n=Sp(e);return $m(n)&&Gm(),Um(),Ce}function vt(e,n,t,i){return xe(e,n,t,i),Ce(),vt}var Q_=(e,n,t,i,r)=>(ka(!0),zy(n[Re],i,Xm()));function zp(e,n,t){let i=B(),r=i[L],o=e+Be,a=r.firstCreatePass?Tp(o,i,8,"ng-container",xp,Zl(),n,t):r.data[o];if(wp(a,i,e,"ng-container",aN),lo(a)){let s=i[L];_p(s,i,a),tp(s,a,i)}return t!=null&&Ka(i,a),zp}function Up(){let e=Le(),n=st(),t=Sp(n);return e.firstCreatePass&&kp(e,t),Up}function sn(e,n,t){return zp(e,n,t),Up(),sn}var aN=(e,n,t,i,r)=>(ka(!0),SD(n[Re],""));function Pn(){return B()}function ln(e,n,t){let i=B(),r=gr();if(an(i,r,n)){let o=Le(),a=mo();l_(a,i,e,n,i[Re],t)}return ln}function be(e,n,t){let i=B(),r=Le(),o=st();return sN(r,i,i[Re],o,e,n,t),be}function sN(e,n,t,i,r,o,a){let s=!0,l=null;if((i.type&3||a)&&(l??=Pa(i,n,o),KI(i,e,n,a,t,r,o,l)&&(s=!1)),s){let c=i.outputs?.[r],d=i.hostDirectiveOutputs?.[r];if(d&&d.length)for(let m=0;m<d.length;m+=2){let p=d[m],f=d[m+1];l??=Pa(i,n,o),Sc(i,n,p,f,r,l)}if(c&&c.length)for(let m of c)l??=Pa(i,n,o),Sc(i,n,m,r,r,l)}}function le(e=1){return ov(e)}function lN(e,n){let t=null,i=LD(e);for(let r=0;r<n.length;r++){let o=n[r];if(o==="*"){t=r;continue}if(i===null?Yy(e,o,!0):BD(i,o))return r}return t}function Oe(e){let n=B()[ft][at];if(!n.projection){let t=e?e.length:1,i=n.projection=kb(t,null),r=i.slice(),o=n.child;for(;o!==null;){if(o.type!==128){let a=e?lN(o,e):0;a!==null&&(r[a]?r[a].projectionNext=o:i[a]=o,r[a]=o)}o=o.next}}}function U(e,n=0,t,i,r,o){let a=B(),s=Le(),l=i?e+1:null;l!==null&&_o(a,s,l,i,r,o,null,t);let c=So(s,Be+e,16,null,t||null);c.projection===null&&(c.projection=n),Km();let m=!a[Ii]||Hm();a[ft][at].projection[c.projection]===null&&l!==null?cN(a,s,l):m&&!Oc(c)&&rI(s,a,c)}function cN(e,n,t){let i=Be+t,r=n.data[i],o=e[i],a=xc(o,r.tView.ssrId),s=Ya(e,r,void 0,{dehydratedView:a});Za(o,s,0,vo(r,a))}function rt(e,n,t,i){return z_(e,n,t,i),rt}function Wt(e,n,t){return B_(e,n,t),Wt}function Q(e){let n=B(),t=Le(),i=Jl();Na(i+1);let r=Op(t,i);if(e.dirty&&zb(n)===((r.metadata.flags&2)===2)){if(r.matches===null)e.reset([]);else{let o=H_(n,i);e.reset(o,_y),e.notifyOnChanges()}return!0}return!1}function X(){return Rp(B(),Jl())}function qc(e,n,t,i,r){return G_(n,z_(e,t,i,r)),qc}function Wc(e,n,t,i){return G_(e,B_(n,t,i)),Wc}function Kc(e=1){Na(Jl()+e)}function yt(e){let n=Yb();return Pm(n,Be+e)}function cc(e,n){return e<<17|n<<2}function wr(e){return e>>17&32767}function dN(e){return(e&2)==2}function uN(e,n){return e&131071|n<<17}function Yf(e){return e|2}function xo(e){return(e&131068)>>2}function mf(e,n){return e&-131069|n<<2}function mN(e){return(e&1)===1}function Zf(e){return e|1}function fN(e,n,t,i,r,o){let a=o?n.classBindings:n.styleBindings,s=wr(a),l=xo(a);e[i]=t;let c=!1,d;if(Array.isArray(t)){let m=t;d=m[1],(d===null||no(m,d)>0)&&(c=!0)}else d=t;if(r)if(l!==0){let p=wr(e[s+1]);e[i+1]=cc(p,s),p!==0&&(e[p+1]=mf(e[p+1],i)),e[s+1]=uN(e[s+1],i)}else e[i+1]=cc(s,0),s!==0&&(e[s+1]=mf(e[s+1],i)),s=i;else e[i+1]=cc(l,0),s===0?s=i:e[l+1]=mf(e[l+1],i),l=i;c&&(e[i+1]=Yf(e[i+1])),Qv(e,d,i,!0),Qv(e,d,i,!1),pN(n,d,e,i,o),a=cc(s,l),o?n.classBindings=a:n.styleBindings=a}function pN(e,n,t,i,r){let o=r?e.residualClasses:e.residualStyles;o!=null&&typeof n=="string"&&no(o,n)>=0&&(t[i+1]=Zf(t[i+1]))}function Qv(e,n,t,i){let r=e[t+1],o=n===null,a=i?wr(r):xo(r),s=!1;for(;a!==0&&(s===!1||o);){let l=e[a],c=e[a+1];hN(l,n)&&(s=!0,e[a+1]=i?Zf(c):Yf(c)),a=i?wr(c):xo(c)}s&&(e[t+1]=i?Yf(r):Zf(r))}function hN(e,n){return e===null||n==null||(Array.isArray(e)?e[1]:e)===n?!0:Array.isArray(e)&&typeof n=="string"?no(e,n)>=0:!1}var _n={textEnd:0,key:0,keyEnd:0,value:0,valueEnd:0};function gN(e){return e.substring(_n.key,_n.keyEnd)}function bN(e){return vN(e),X_(e,J_(e,0,_n.textEnd))}function X_(e,n){let t=_n.textEnd;return t===n?-1:(n=_n.keyEnd=yN(e,_n.key=n,t),J_(e,n,t))}function vN(e){_n.key=0,_n.keyEnd=0,_n.value=0,_n.valueEnd=0,_n.textEnd=e.length}function J_(e,n,t){for(;n<t&&e.charCodeAt(n)<=32;)n++;return n}function yN(e,n,t){for(;n<t&&e.charCodeAt(n)>32;)n++;return n}function Co(e,n,t){return ex(e,n,t,!1),Co}function Z(e,n){return ex(e,n,null,!0),Z}function wn(e){xN(IN,_N,e,!0)}function _N(e,n){for(let t=bN(n);t>=0;t=X_(n,t))Ul(e,gN(n),!0)}function ex(e,n,t,i){let r=B(),o=Le(),a=Ql(2);if(o.firstUpdatePass&&nx(o,e,a,i),n!==Dt&&an(r,a,n)){let s=o.data[vn()];ix(o,s,r,r[Re],e,r[a+1]=NN(n,t),i,a)}}function xN(e,n,t,i){let r=Le(),o=Ql(2);r.firstUpdatePass&&nx(r,null,o,i);let a=B();if(t!==Dt&&an(a,o,t)){let s=r.data[vn()];if(rx(s,i)&&!tx(r,o)){let l=i?s.classesWithoutHost:s.stylesWithoutHost;l!==null&&(t=Pl(l,t||"")),Kf(r,s,a,t,i)}else MN(r,s,a,a[Re],a[o+1],a[o+1]=DN(e,n,t),i,o)}}function tx(e,n){return n>=e.expandoStartIndex}function nx(e,n,t,i){let r=e.data;if(r[t+1]===null){let o=r[vn()],a=tx(e,t);rx(o,i)&&n===null&&!a&&(n=!1),n=wN(r,o,n,i),fN(r,o,n,t,a,i)}}function wN(e,n,t,i){let r=tv(e),o=i?n.residualClasses:n.residualStyles;if(r===null)(i?n.classBindings:n.styleBindings)===0&&(t=ff(null,e,n,t,i),t=Ua(t,n.attrs,i),o=null);else{let a=n.directiveStylingLast;if(a===-1||e[a]!==r)if(t=ff(r,e,n,t,i),o===null){let l=SN(e,n,i);l!==void 0&&Array.isArray(l)&&(l=ff(null,e,n,l[1],i),l=Ua(l,n.attrs,i),CN(e,n,i,l))}else o=EN(e,n,i)}return o!==void 0&&(i?n.residualClasses=o:n.residualStyles=o),t}function SN(e,n,t){let i=t?n.classBindings:n.styleBindings;if(xo(i)!==0)return e[wr(i)]}function CN(e,n,t,i){let r=t?n.classBindings:n.styleBindings;e[wr(r)]=i}function EN(e,n,t){let i,r=n.directiveEnd;for(let o=1+n.directiveStylingLast;o<r;o++){let a=e[o].hostAttrs;i=Ua(i,a,t)}return Ua(i,n.attrs,t)}function ff(e,n,t,i,r){let o=null,a=t.directiveEnd,s=t.directiveStylingLast;for(s===-1?s=t.directiveStart:s++;s<a&&(o=n[s],i=Ua(i,o.hostAttrs,r),o!==e);)s++;return e!==null&&(t.directiveStylingLast=s),i}function Ua(e,n,t){let i=t?1:2,r=-1;if(n!==null)for(let o=0;o<n.length;o++){let a=n[o];typeof a=="number"?r=a:r===i&&(Array.isArray(e)||(e=e===void 0?[]:["",e]),Ul(e,a,t?!0:n[++o]))}return e===void 0?null:e}function DN(e,n,t){if(t==null||t==="")return gt;let i=[],r=Gt(t);if(Array.isArray(r))for(let o=0;o<r.length;o++)e(i,r[o],!0);else if(r instanceof Set)for(let o of r)e(i,o,!0);else if(typeof r=="object")for(let o in r)Object.hasOwn(r,o)&&e(i,o,r[o]);else typeof r=="string"&&n(i,r);return i}function IN(e,n,t){let i=String(n);i!==""&&!i.includes(" ")&&Ul(e,i,t)}function MN(e,n,t,i,r,o,a,s){r===Dt&&(r=gt);let l=0,c=0,d=0<r.length?r[0]:null,m=0<o.length?o[0]:null;for(;d!==null||m!==null;){let p=l<r.length?r[l+1]:void 0,f=c<o.length?o[c+1]:void 0,h=null,g;d===m?(l+=2,c+=2,p!==f&&(h=m,g=f)):m===null||d!==null&&d<m?(l+=2,h=d):(c+=2,h=m,g=f),h!==null&&ix(e,n,t,i,h,g,a,s),d=l<r.length?r[l]:null,m=c<o.length?o[c]:null}}function ix(e,n,t,i,r,o,a,s){if(!(n.type&3))return;let l=e.data,c=l[s+1],d=mN(c)?Xv(l,n,t,r,xo(c),a):void 0;if(!Ac(d)){Ac(o)||dN(c)&&(o=Xv(l,null,t,r,s,a));let m=Fm(vn(),t);aI(i,a,m,r,o)}}function Xv(e,n,t,i,r,o){let a=n===null,s;for(;r>0;){let l=e[r],c=Array.isArray(l),d=c?l[1]:l,m=d===null,p=t[r+1];p===Dt&&(p=m?gt:void 0);let f=m?Hl(p,i):d===i?p:void 0;if(c&&!Ac(f)&&(f=Hl(l,i)),Ac(f)&&(s=f,a))return s;let h=e[r+1];r=a?wr(h):xo(h)}if(n!==null){let l=o?n.residualClasses:n.residualStyles;l!=null&&(s=Hl(l,i))}return s}function Ac(e){return e!==void 0}function NN(e,n){return e==null||e===""||(typeof n=="string"?e=Gt(e)+n:typeof e=="object"&&(e=ya(Gt(e)))),e}function rx(e,n){return(e.flags&(n?8:16))!==0}function x(e,n=""){let t=B(),i=Le(),r=e+Be,o=i.firstCreatePass?So(i,r,1,n,null):i.data[r],a=TN(i,t,o,n);t[r]=a,nc()&&hp(i,t,a,o),uo(o,!1)}var TN=(e,n,t,i)=>(ka(!0),xD(n[Re],i));function ox(e,n,t,i=""){return an(e,gr(),t)?n+to(t)+i:Dt}function kN(e,n,t,i,r,o=""){let a=Zb(),s=T_(e,a,t,r);return Ql(2),s?n+to(t)+i+to(r)+o:Dt}function cn(e){return Ln("",e),cn}function Ln(e,n,t){let i=B(),r=ox(i,e,n,t);return r!==Dt&&ax(i,vn(),r),Ln}function Yc(e,n,t,i,r){let o=B(),a=kN(o,e,n,t,i,r);return a!==Dt&&ax(o,vn(),a),Yc}function ax(e,n,t){let i=Fm(n,e);wD(e[Re],i,t)}function Hp(e,n,t=""){return ox(B(),e,n,t)}function Jv(e,n,t){let i=Le();i.firstCreatePass&&sx(n,i.data,i.blueprint,ti(e),t)}function sx(e,n,t,i,r){if(e=mt(e),Array.isArray(e))for(let o=0;o<e.length;o++)sx(e[o],n,t,i,r);else{let o=Le(),a=B(),s=st(),l=lr(e)?e:mt(e.provide),c=Tm(e),d=s.providerIndexes&1048575,m=s.directiveStart,p=s.providerIndexes>>20;if(lr(e)||!e.multi){let f=new _r(c,r,he,null),h=hf(l,n,r?d:d+p,m);h===-1?(vf(vc(s,a),o,l),pf(o,e,n.length),n.push(l),s.directiveStart++,s.directiveEnd++,r&&(s.providerIndexes+=1048576),t.push(f),a.push(f)):(t[h]=f,a[h]=f)}else{let f=hf(l,n,d+p,m),h=hf(l,n,d,d+p),g=f>=0&&t[f],D=h>=0&&t[h];if(r&&!D||!r&&!g){vf(vc(s,a),o,l);let P=ON(r?RN:AN,t.length,r,i,c,e);!r&&D&&(t[h].providerFactory=P),pf(o,e,n.length,0),n.push(l),s.directiveStart++,s.directiveEnd++,r&&(s.providerIndexes+=1048576),t.push(P),a.push(P)}else{let P=lx(t[r?h:f],c,!r&&i);pf(o,e,f>-1?f:h,P)}!r&&i&&D&&t[h].componentProviders++}}}function pf(e,n,t,i){let r=lr(n),o=Pb(n);if(r||o){let l=(o?mt(n.useClass):n).prototype.ngOnDestroy;if(l){let c=e.destroyHooks||(e.destroyHooks=[]);if(!r&&n.multi){let d=c.indexOf(t);d===-1?c.push(t,[i,l]):c[d+1].push(i,l)}else c.push(t,l)}}}function lx(e,n,t){return t&&e.componentProviders++,e.multi.push(n)-1}function hf(e,n,t,i){for(let r=t;r<i;r++)if(n[r]===e)return r;return-1}function AN(e,n,t,i,r){return Qf(this.multi,[])}function RN(e,n,t,i,r){let o=this.multi,a;if(this.providerFactory){let s=this.providerFactory.componentProviders,l=ja(i,i[L],this.providerFactory.index,r);a=l.slice(0,s),Qf(o,a);for(let c=s;c<l.length;c++)a.push(l[c])}else a=[],Qf(o,a);return a}function Qf(e,n){for(let t=0;t<e.length;t++){let i=e[t];n.push(i())}return n}function ON(e,n,t,i,r,o){let a=new _r(e,t,he,null);return a.multi=[],a.index=n,a.componentProviders=0,lx(a,r,i&&!t),a}function je(e,n){return t=>{t.providersResolver=(i,r)=>Jv(i,r?r(e):e,!1),n&&(t.viewProvidersResolver=(i,r)=>Jv(i,r?r(n):n,!0))}}function jn(e,n){let t=Ma()+e,i=B();return i[t]===Dt?Ip(i,t,n()):qI(i,t)}function Pi(e,n,t){return dx(B(),Ma(),e,n,t)}function $p(e,n,t,i,r){return FN(B(),Ma(),e,n,t,i,r)}function cx(e,n){let t=e[n];return t===Dt?void 0:t}function dx(e,n,t,i,r,o){let a=n+t;return an(e,a,r)?Ip(e,a+1,o?i.call(o,r):i(r)):cx(e,a+1)}function FN(e,n,t,i,r,o,a,s){let l=n+t;return WI(e,l,r,o,a)?Ip(e,l+3,s?i.call(s,r,o,a):i(r,o,a)):cx(e,l+3)}function ts(e,n){let t=Le(),i,r=e+Be;t.firstCreatePass?(i=PN(n,t.pipeRegistry),t.data[r]=i,i.onDestroy&&(t.destroyHooks??=[]).push(r,i.onDestroy)):i=t.data[r];let o=i.factory||(i.factory=xi(i.type,!0)),a,s=wt(he);try{let l=bc(!1),c=o();return bc(l),Lm(t,B(),r,c),c}finally{wt(s)}}function PN(e,n){if(n)for(let t=n.length-1;t>=0;t--){let i=n[t];if(e===i.name)return i}}function ns(e,n,t){let i=e+Be,r=B(),o=Pm(r,i);return LN(r,i)?dx(r,Ma(),n,o.transform,t,o):o.transform(t)}function LN(e,n){return e[L].data[n].pure}function Cr(e,n){return Vc(e,n)}var ux=(()=>{class e{applicationErrorHandler=u(Ht);appRef=u(Fn);taskService=u(ni);ngZone=u(q);zonelessEnabled=u(Ra);tracing=u(si,{optional:!0});zoneIsDefined=typeof Zone<"u"&&!!Zone.root.run;schedulerTickApplyArgs=[{data:{__scheduler_tick__:!0}}];subscriptions=new pe;innerNgZone=this.zoneIsDefined?this.ngZone._inner??null:null;scheduleInRootZone=!this.zonelessEnabled&&this.zoneIsDefined&&(u(rf,{optional:!0})??!1);cancelScheduledCallback=null;useMicrotaskScheduler=!1;runningTick=!1;pendingRenderTaskId=null;constructor(){this.subscriptions.add(this.appRef.afterTick.subscribe(()=>{let t=this.taskService.add();if(!this.runningTick&&(this.cleanup(),!this.zonelessEnabled||this.appRef.includeAllTestViews)){this.taskService.remove(t);return}this.switchToMicrotaskScheduler(),this.taskService.remove(t)})),this.subscriptions.add(this.ngZone.onUnstable.subscribe(()=>{this.runningTick||this.cleanup()}))}switchToMicrotaskScheduler(){this.ngZone.runOutsideAngular(()=>{let t=this.taskService.add();this.useMicrotaskScheduler=!0,queueMicrotask(()=>{this.useMicrotaskScheduler=!1,this.taskService.remove(t)})})}notify(t){if(!this.zonelessEnabled&&t===5)return;switch(t){case 0:case 2:{this.appRef.dirtyFlags|=2;break}case 3:case 4:case 5:case 1:{this.appRef.dirtyFlags|=4;break}case 6:{this.appRef.dirtyFlags|=2;break}case 12:{this.appRef.dirtyFlags|=16;break}case 13:{this.appRef.dirtyFlags|=2;break}case 11:break;default:this.appRef.dirtyFlags|=8}if(this.appRef.dirtyFlags!==0&&!this.appRef.destroyed&&(this.appRef.tracingSnapshot=this.tracing?.snapshot(this.appRef.tracingSnapshot)??null),!this.shouldScheduleTick())return;let i=this.useMicrotaskScheduler?cv:ef;this.pendingRenderTaskId=this.taskService.add(),this.scheduleInRootZone?this.cancelScheduledCallback=Zone.root.run(()=>i(()=>this.tick())):this.cancelScheduledCallback=this.ngZone.runOutsideAngular(()=>i(()=>this.tick()))}shouldScheduleTick(){return!(this.appRef.destroyed||this.pendingRenderTaskId!==null||this.runningTick||this.appRef._runningTick||!this.zonelessEnabled&&this.innerNgZone!==null&&this.isInNgZone())}isInNgZone(){let t=Zone.current;for(;t;){if(t===this.innerNgZone)return!0;t=t.parent}return!1}tick(){if(this.runningTick||this.appRef.destroyed)return;if(this.appRef.dirtyFlags===0){this.appRef.tracingSnapshot?.dispose(),this.appRef.tracingSnapshot=null,this.cleanup();return}!this.zonelessEnabled&&this.appRef.dirtyFlags&7&&(this.appRef.dirtyFlags|=1);let t=this.taskService.add();try{this.ngZone.run(()=>{this.runningTick=!0,this.appRef._tick()},void 0,this.schedulerTickApplyArgs)}catch(i){this.applicationErrorHandler(i)}finally{this.taskService.remove(t),this.cleanup()}}ngOnDestroy(){this.subscriptions.unsubscribe(),this.cleanup()}cleanup(){if(this.runningTick=!1,this.cancelScheduledCallback?.(),this.cancelScheduledCallback=null,this.pendingRenderTaskId!==null){let t=this.pendingRenderTaskId;this.pendingRenderTaskId=null,this.taskService.remove(t)}}static \u0275fac=function(i){return new(i||e)};static \u0275prov=T({token:e,factory:e.\u0275fac})}return e})();function mx(){return[{provide:Mn,useExisting:ux},{provide:q,useClass:va},{provide:Ra,useValue:!0}]}var Gp=(()=>{class e{compileModuleSync(t){return new Nc(t)}compileModuleAsync(t){return Promise.resolve(this.compileModuleSync(t))}clearCache(){}clearCacheFor(t){}getModuleId(t){}static \u0275fac=function(i){return new(i||e)};static \u0275prov=T({token:e,factory:e.\u0275fac})}return e})();var Zc=class{destroyed=!1;listeners=null;errorHandler=u(bt,{optional:!0});isEmitting=!1;hasNullListeners=!1;destroyRef=u(Xe);constructor(){this.destroyRef.onDestroy(()=>{this.destroyed=!0,this.listeners=null})}subscribe(n){if(this.destroyed)throw new E(953,!1);return(this.listeners??=[]).push(n),{unsubscribe:()=>{let t=this.listeners?this.listeners.indexOf(n):-1;t>-1&&(this.isEmitting?(this.hasNullListeners=!0,this.listeners[t]=null):this.listeners.splice(t,1))}}}emit(n){if(this.destroyed){console.warn(hn(953,!1));return}if(this.listeners===null)return;this.isEmitting=!0;let t=N(null);try{for(let i of this.listeners)try{i!==null&&i(n)}catch(r){this.errorHandler?.handleError(r)}}finally{this.hasNullListeners&&(this.hasNullListeners=!1,this.listeners&&jN(this.listeners)),N(t),this.isEmitting=!1}}};function jN(e){let n=e.length-1;for(;n>-1;)e[n]===null&&e.splice(n,1),n--}function tt(e,n){return oa(e,n?.equal)}function ne(e){return Gg(e)}var VN=e=>e;function Qc(e,n){if(typeof e=="function"){let t=Uu(e,VN,n?.equal);return fx(t,void 0,n?.set)}else{let t=Uu(e.source,e.computation,e.equal);return fx(t,void 0,e.set)}}function fx(e,n,t){let i=e[Ze],r=e;if(t!==void 0){let o=a=>Hu(i,a);r.set=a=>t(a,o),r.update=a=>t(a(ne(e)),o)}else r.set=o=>Hu(i,o),r.update=o=>$g(i,o);return r.asReadonly=ic.bind(e),r}function _x(e,n){let t=Object.create(ry);t.value=e,t.transformFn=n?.transform;function i(){if(Gn(t),t.value===Rc){let r=null;throw new E(-950,r)}return t.value}return i[Ze]=t,i}var Li=class{attributeName;constructor(n){this.attributeName=n}__NG_ELEMENT_ID__=()=>$a(this.attributeName);toString(){return`HostAttributeToken ${this.attributeName}`}};function Zp(e){return nT(e)?e.default:e}function nT(e){return e&&typeof e=="object"&&"default"in e}function xx(e){return new Zc}function px(e,n){return _x(e,n)}function iT(e){return _x(Rc,e)}var Kt=(px.required=iT,px);function hx(e,n){return Fp(n)}function rT(e,n){return Pp(n)}var is=(hx.required=rT,hx);function gx(e,n){return Fp(n)}function oT(e,n){return Pp(n)}var wx=(gx.required=oT,gx);var aT=1e4;var l4=aT-1e3;var $e=(()=>{class e{static __NG_ELEMENT_ID__=sT}return e})();function sT(e){return lT(st(),B(),(e&16)===16)}function lT(e,n,t){if(ei(e)&&!t){let i=rn(e.index,n);return new Ai(i,i)}else if(e.type&175){let i=n[ft];return new Ai(i,n)}return null}var Wp=new _(""),cT=new _("");function Xc(e){return!e.moduleRef}function dT(e){let n=Xc(e)?e.r3Injector:e.moduleRef.injector,t=n.get(q);return t.run(()=>{Xc(e)?e.r3Injector.resolveInjectorInitializers():e.moduleRef.resolveInjectorInitializers();let i=n.get(Ht),r;if(t.runOutsideAngular(()=>{r=t.onError.subscribe({next:i})}),Xc(e)){let a=()=>n.destroy(),s=e.platformInjector.get(Wp);s.add(a),n.onDestroy(()=>{r.unsubscribe(),s.delete(a)})}else{let a=()=>e.moduleRef.destroy(),s=e.platformInjector.get(Wp);s.add(a),e.moduleRef.onDestroy(()=>{La(e.allPlatformModules,e.moduleRef),r.unsubscribe(),s.delete(a)})}let o=(a,s)=>{if(!n.destroyed){if(!n.get(cT,!0)){s?.();return}a()}};return mT(i,t,n,()=>{let a=n.get(ni),s=a.add(),l=n.get(Lp);if(Xc(e)){let c=n.get(Fn);return l.runInitializers(),l.donePromise.then(()=>(o(()=>{e.rootComponent!==void 0&&c.bootstrap(e.rootComponent)}),c)).finally(()=>{a.remove(s)})}return l.runInitializers(),l.donePromise.then(()=>(o(()=>uT?.(e.moduleRef,e.allPlatformModules),()=>e.allPlatformModules.push(e.moduleRef)),e.moduleRef)).finally(()=>{a.remove(s)})})})}var uT;function mT(e,n,t,i){try{let r=i();return On(r)?r.catch(o=>{throw t.destroyed||n.runOutsideAngular(()=>e(o)),o}):r}catch(r){throw t.destroyed||n.runOutsideAngular(()=>e(r)),r}}var Jc=null;function fT(e=[],n){return ke.create({name:n,providers:[{provide:Ca,useValue:"platform"},{provide:Wp,useValue:new Set([()=>Jc=null])},...e]})}function pT(e=[]){if(Jc)return Jc;let n=fT(e);return Jc=n,Z_(),hT(n),n}function hT(e){let n=e.get(rc,null);it(e,()=>{n?.forEach(t=>t())})}function Sx(e){let{rootComponent:n,appProviders:t,platformProviders:i,platformRef:r}=e;Te(ye.BootstrapApplicationStart);try{let o=r?.injector??pT(i),a=[mx(),pv,...t||[]],s=new za({providers:a,parent:o,debugName:"",runEnvironmentInitializers:!1});if(r?.destroyed){let l=s.injector.get(Fn);return s.injector.destroy(),Promise.resolve(l)}return dT({r3Injector:s.injector,platformInjector:o,rootComponent:n})}catch(o){return Promise.reject(o)}finally{Te(ye.BootstrapApplicationEnd)}}function we(e){return typeof e=="boolean"?e:e!=null&&e!=="false"}function Eo(e,n=NaN){return!isNaN(parseFloat(e))&&!isNaN(Number(e))?Number(e):n}var qp=Symbol("NOT_SET"),Cx=new Set,gT=$(v({},$r),{kind:"afterRenderEffectPhase",consumerIsAlwaysLive:!0,consumerAllowSignalWrites:!0,value:qp,cleanup:null,consumerMarkedDirty(){if(this.sequence.impl.executing){if(this.sequence.lastPhase===null||this.sequence.lastPhase<this.phase)return;this.sequence.erroredOrDestroyed=!0}this.sequence.scheduler.notify(7)},phaseFn(e){if(this.sequence.lastPhase=this.phase,!this.dirty)return this.signal;if(this.dirty=!1,this.value!==qp&&!Ur(this))return this.signal;try{for(let r of this.cleanup??Cx)r()}finally{this.cleanup?.clear()}let n=[];e!==void 0&&n.push(e),n.push(this.registerCleanupFn);let t=qn(this),i;try{i=this.userFn.apply(null,n)}finally{hi(this,t)}return(this.value===qp||!this.equal(this.value,i))&&(this.value=i,this.version++),this.signal}}),Kp=class extends _c{scheduler;lastPhase=null;nodes=[void 0,void 0,void 0,void 0];onDestroyFns=null;constructor(n,t,i,r,o,a=null,s){super(n,[void 0,void 0,void 0,void 0],i,!1,o.get(Xe),a),this.scheduler=r;for(let l of fp){let c=t[l];if(c===void 0)continue;let d=Object.create(gT);d.sequence=this,d.phase=l,d.userFn=c,d.dirty=!0,d.signal=()=>(Gn(d),d.value),d.signal[Ze]=d,d.registerCleanupFn=m=>(d.cleanup??=new Set).add(m),this.nodes[l]=d,this.hooks[l]=m=>d.phaseFn(m)}}afterRun(){super.afterRun(),this.lastPhase=null}destroy(){if(this.onDestroyFns!==null)for(let n of this.onDestroyFns)n();super.destroy();for(let n of this.nodes)if(n)try{for(let t of n.cleanup??Cx)t()}finally{gi(n)}}};function Qp(e,n){let t=n?.injector??u(ke),i=t.get(Mn),r=t.get(mp),o=t.get(si,null,{optional:!0});r.impl??=t.get(Qy);let a=e;typeof a=="function"&&(a={mixedReadWrite:e});let s=t.get(Aa,null,{optional:!0}),l=new Kp(r.impl,[a.earlyRead,a.write,a.mixedReadWrite,a.read],s?.view,i,t,o?.snapshot(null),void 0);return r.impl.register(l),l}function Xp(e,n){let t=Si(e),i=n.elementInjector||ro(),o=new yo(t).create(i,n.projectableNodes,n.hostElement,n.environmentInjector,n.directives,n.bindings);return n.onError&&(o.hostView._lView[so]=n.onError),o}var Ex=null;function dn(){return Ex}function Jp(e){Ex??=e}var rs=class{},Er=(()=>{class e{historyGo(t){throw new Error("")}static \u0275fac=function(i){return new(i||e)};static \u0275prov=oe({token:e,factory:()=>u(Dx),providedIn:"platform"})}return e})();var Dx=(()=>{class e extends Er{_location;_history;_doc=u(se);constructor(){super(),this._location=window.location,this._history=window.history}getBaseHrefFromDOM(){return dn().getBaseHref(this._doc)}onPopState(t){let i=dn().getGlobalEventTarget(this._doc,"window");return i.addEventListener("popstate",t,!1),()=>i.removeEventListener("popstate",t)}onHashChange(t){let i=dn().getGlobalEventTarget(this._doc,"window");return i.addEventListener("hashchange",t,!1),()=>i.removeEventListener("hashchange",t)}get href(){return this._location.href}get protocol(){return this._location.protocol}get hostname(){return this._location.hostname}get port(){return this._location.port}get pathname(){return this._location.pathname}get search(){return this._location.search}get hash(){return this._location.hash}set pathname(t){this._location.pathname=t}pushState(t,i,r){this._history.pushState(t,i,r)}replaceState(t,i,r){(r===""?this.href:new URL(r,this._doc.baseURI).href)===this.href?this._history.replaceState(t,i):this._history.replaceState(t,i,r)}forward(){this._history.forward()}back(){this._history.back()}historyGo(t=0){this._history.go(t)}getState(){return this._history.state}static \u0275fac=function(i){return new(i||e)};static \u0275prov=oe({token:e,factory:()=>new e,providedIn:"platform"})}return e})();function Nx(e,n){return e?n?e.endsWith("/")?n.startsWith("/")?e+n.slice(1):e+n:n.startsWith("/")?e+n:`${e}/${n}`:e:n}function Ix(e){let n=e.search(/#|\?|$/);return e[n-1]==="/"?e.slice(0,n-1)+e.slice(n):e}function Vi(e){return e&&e[0]!=="?"?`?${e}`:e}var Do=(()=>{class e{historyGo(t){throw new Error("")}static \u0275fac=function(i){return new(i||e)};static \u0275prov=oe({token:e,factory:()=>u(Tx),providedIn:"root"})}return e})(),bT=new _(""),Tx=(()=>{class e extends Do{_platformLocation;_baseHref;_removeListenerFns=[];constructor(t,i){super(),this._platformLocation=t,this._baseHref=i??this._platformLocation.getBaseHrefFromDOM()??u(se).location?.origin??""}ngOnDestroy(){for(;this._removeListenerFns.length;)this._removeListenerFns.pop()()}onPopState(t){this._removeListenerFns.push(this._platformLocation.onPopState(t),this._platformLocation.onHashChange(t))}getBaseHref(){return this._baseHref}prepareExternalUrl(t){return Nx(this._baseHref,t)}path(t=!1){let i=this._platformLocation.pathname+Vi(this._platformLocation.search),r=this._platformLocation.hash;return r&&t?`${i}${r}`:i}pushState(t,i,r,o){let a=this.prepareExternalUrl(r+Vi(o));this._platformLocation.pushState(t,i,a)}replaceState(t,i,r,o){let a=this.prepareExternalUrl(r+Vi(o));this._platformLocation.replaceState(t,i,a)}forward(){this._platformLocation.forward()}back(){this._platformLocation.back()}getState(){return this._platformLocation.getState()}historyGo(t=0){this._platformLocation.historyGo?.(t)}static \u0275fac=function(i){return new(i||e)(F(Er),F(bT,8))};static \u0275prov=oe({token:e,factory:e.\u0275fac,providedIn:"root"})}return e})();var Dr=(()=>{class e{_subject=new k;_basePath;_locationStrategy;_urlChangeListeners=[];_urlChangeSubscription=null;constructor(t){this._locationStrategy=t;let i=this._locationStrategy.getBaseHref();this._basePath=_T(Ix(Mx(i))),this._locationStrategy.onPopState(r=>{let o={url:this.path(!0),pop:!0,state:r.state,type:r.type};r.hasUAVisualTransition&&(o.hasUAVisualTransition=!0),this._subject.next(o)})}ngOnDestroy(){this._urlChangeSubscription?.unsubscribe(),this._urlChangeListeners=[]}path(t=!1){return this.normalize(this._locationStrategy.path(t))}getState(){return this._locationStrategy.getState()}isCurrentPathEqualTo(t,i=""){return this.path()==this.normalize(t+Vi(i))}normalize(t){return e.stripTrailingSlash(yT(this._basePath,Mx(t)))}prepareExternalUrl(t){return t&&t[0]!=="/"&&(t="/"+t),this._locationStrategy.prepareExternalUrl(t)}go(t,i="",r=null){this._locationStrategy.pushState(r,"",t,i),this._notifyUrlChangeListeners(this.prepareExternalUrl(t+Vi(i)),r)}replaceState(t,i="",r=null){this._locationStrategy.replaceState(r,"",t,i),this._notifyUrlChangeListeners(this.prepareExternalUrl(t+Vi(i)),r)}forward(){this._locationStrategy.forward()}back(){this._locationStrategy.back()}historyGo(t=0){this._locationStrategy.historyGo?.(t)}onUrlChange(t){return this._urlChangeListeners.push(t),this._urlChangeSubscription??=this.subscribe(i=>{this._notifyUrlChangeListeners(i.url,i.state)}),()=>{let i=this._urlChangeListeners.indexOf(t);i>-1&&this._urlChangeListeners.splice(i,1),this._urlChangeListeners.length===0&&(this._urlChangeSubscription?.unsubscribe(),this._urlChangeSubscription=null)}}_notifyUrlChangeListeners(t="",i){this._urlChangeListeners.forEach(r=>r(t,i))}subscribe(t,i,r){return this._subject.subscribe({next:t,error:i??void 0,complete:r??void 0})}static normalizeQueryParams=Vi;static joinWithSlash=Nx;static stripTrailingSlash=Ix;static \u0275fac=function(i){return new(i||e)(F(Do))};static \u0275prov=oe({token:e,factory:()=>vT(),providedIn:"root"})}return e})();function vT(){return new Dr(F(Do))}function yT(e,n){if(!e||!n.startsWith(e))return n;let t=n.substring(e.length);return t===""||["/",";","?","#"].includes(t[0])?t:n}function Mx(e){return e.replace(/\/index\.html$/,"")}function _T(e){if(new RegExp("^(https?:)?//").test(e)){let[,t]=e.split(/\/\/[^\/]+/);return t}return e}var Io=(()=>{class e{_viewContainerRef;_viewRef=null;ngTemplateOutletContext=null;ngTemplateOutlet=null;ngTemplateOutletInjector=null;injector=u(ke);constructor(t){this._viewContainerRef=t}ngOnChanges(t){if(this._shouldRecreateView(t)){let i=this._viewContainerRef;if(this._viewRef&&i.remove(i.indexOf(this._viewRef)),!this.ngTemplateOutlet){this._viewRef=null;return}let r=this._createContextForwardProxy();this._viewRef=i.createEmbeddedView(this.ngTemplateOutlet,r,{injector:this._getInjector()})}}_getInjector(){return this.ngTemplateOutletInjector==="outlet"?this.injector:this.ngTemplateOutletInjector??void 0}_shouldRecreateView(t){return!!t.ngTemplateOutlet||!!t.ngTemplateOutletInjector}_createContextForwardProxy(){return new Proxy({},{set:(t,i,r)=>this.ngTemplateOutletContext?Reflect.set(this.ngTemplateOutletContext,i,r):!1,get:(t,i,r)=>{if(this.ngTemplateOutletContext)return Reflect.get(this.ngTemplateOutletContext,i,r)}})}static \u0275fac=function(i){return new(i||e)(he(Ft))};static \u0275dir=M({type:e,selectors:[["","ngTemplateOutlet",""]],inputs:{ngTemplateOutletContext:"ngTemplateOutletContext",ngTemplateOutlet:"ngTemplateOutlet",ngTemplateOutletInjector:"ngTemplateOutletInjector"},features:[Je]})}return e})();function xT(e,n){return new E(2100,!1)}var eh=class{createSubscription(n,t,i){return ne(()=>n.subscribe({next:t,error:i}))}dispose(n){ne(()=>n.unsubscribe())}},th=class{createSubscription(n,t,i){return n.then(r=>t?.(r),r=>i?.(r)),{unsubscribe:()=>{t=null,i=null}}}dispose(n){n.unsubscribe()}},wT=new th,ST=new eh,nh=(()=>{class e{_ref;_latestValue=null;markForCheckOnValueUpdate=!0;_subscription=null;_obj=null;_strategy=null;applicationErrorHandler=u(Ht);constructor(t){this._ref=t}ngOnDestroy(){this._subscription&&this._dispose(),this._ref=null}transform(t){if(!this._obj){if(t)try{this.markForCheckOnValueUpdate=!1,this._subscribe(t)}finally{this.markForCheckOnValueUpdate=!0}return this._latestValue}return t!==this._obj?(this._dispose(),this.transform(t)):this._latestValue}_subscribe(t){this._obj=t,this._strategy=this._selectStrategy(t),this._subscription=this._strategy.createSubscription(t,i=>this._updateLatestValue(t,i),i=>this.applicationErrorHandler(i))}_selectStrategy(t){if(On(t))return wT;if(zc(t))return ST;throw xT(e,t)}_dispose(){this._strategy.dispose(this._subscription),this._latestValue=null,this._subscription=null,this._obj=null}_updateLatestValue(t,i){t===this._obj&&(this._latestValue=i,this.markForCheckOnValueUpdate&&this._ref?.markForCheck())}static \u0275fac=function(i){return new(i||e)(he($e,16))};static \u0275pipe=Xa({name:"async",type:e,pure:!1})}return e})();function os(e,n){n=encodeURIComponent(n);for(let t of e.split(";")){let i=t.indexOf("="),[r,o]=i==-1?[t,""]:[t.slice(0,i),t.slice(i+1)];if(r.trim()!==n)continue;let a=o;try{a=decodeURIComponent(o)}catch(s){}return a.length>1&&a[0]==='"'&&a[a.length-1]==='"'&&(a=a.slice(1,-1)),a}return null}var ih="browser";function kx(e){return e===ih}var as=class{_doc;constructor(n){this._doc=n}manager},td=(()=>{class e extends as{constructor(t){super(t)}supports(t){return!0}addEventListener(t,i,r,o){return t.addEventListener(i,r,o),()=>this.removeEventListener(t,i,r,o)}removeEventListener(t,i,r,o){return t.removeEventListener(i,r,o)}static \u0275fac=function(i){return new(i||e)(F(se))};static \u0275prov=oe({token:e,factory:e.\u0275fac})}return e})(),rd=new _(""),sh=(()=>{class e{_zone;_plugins;_eventNameToPlugin=new Map;constructor(t,i){this._zone=i,t.forEach(a=>{a.manager=this});let r=t.filter(a=>!(a instanceof td));this._plugins=r.slice().reverse();let o=t.find(a=>a instanceof td);o&&this._plugins.push(o)}addEventListener(t,i,r,o){return this._findPluginFor(i).addEventListener(t,i,r,o)}getZone(){return this._zone}_findPluginFor(t){let i=this._eventNameToPlugin.get(t);if(i)return i;if(i=this._plugins.find(o=>o.supports(t)),!i)throw new E(-5101,!1);return this._eventNameToPlugin.set(t,i),i}static \u0275fac=function(i){return new(i||e)(F(rd),F(q))};static \u0275prov=oe({token:e,factory:e.\u0275fac})}return e})(),rh="ng-app-id";function Ax(e){for(let n of e)n.remove()}function Rx(e,n){let t=n.createElement("style");return t.textContent=e,t}function NT(e,n,t,i){let r=e.head?.querySelectorAll(`style[${rh}="${n}"],link[${rh}="${n}"]`);if(!r||r.length===0)return!1;for(let o of r)o.removeAttribute(rh),o instanceof HTMLLinkElement?i.set(o.href.slice(o.href.lastIndexOf("/")+1),{usage:0,elements:[o]}):o.textContent&&t.set(o.textContent,{usage:0,elements:[o]});return!0}function ah(e,n){let t=n.createElement("link");return t.setAttribute("rel","stylesheet"),t.setAttribute("href",e),t}var lh=(()=>{class e{doc;appId;nonce;inline=new Map;external=new Map;hosts=new Set;constructor(t,i,r,o={}){this.doc=t,this.appId=i,this.nonce=r,NT(t,i,this.inline,this.external)&&this.hosts.add(t.head)}addStyles(t,i){for(let r of t)this.addUsage(r,this.inline,Rx);i?.forEach(r=>this.addUsage(r,this.external,ah))}removeStyles(t,i){for(let r of t)this.removeUsage(r,this.inline);i?.forEach(r=>this.removeUsage(r,this.external))}addUsage(t,i,r){let o=i.get(t);o?o.usage++:i.set(t,{usage:1,elements:[...this.hosts].map(a=>this.addElement(a,r(t,this.doc)))})}removeUsage(t,i){let r=i.get(t);r&&(r.usage--,r.usage<=0&&(Ax(r.elements),i.delete(t)))}ngOnDestroy(){for(let[,{elements:t}]of[...this.inline,...this.external])Ax(t);this.hosts.clear()}addHost(t){if(!this.hosts.has(t)){this.hosts.add(t);for(let[i,{elements:r}]of this.inline)r.push(this.addElement(t,Rx(i,this.doc)));for(let[i,{elements:r}]of this.external)r.push(this.addElement(t,ah(i,this.doc)))}}removeHost(t){this.hosts.delete(t);for(let i of[...this.inline.values(),...this.external.values()]){let r=[];for(let o of i.elements)o.parentNode===t?o.remove():r.push(o);i.elements=r}}addElement(t,i){return this.nonce&&i.setAttribute("nonce",this.nonce),t.appendChild(i)}static \u0275fac=function(i){return new(i||e)(F(se),F(br),F(ki,8),F(vr))};static \u0275prov=oe({token:e,factory:e.\u0275fac})}return e})(),oh={svg:"http://www.w3.org/2000/svg",xhtml:"http://www.w3.org/1999/xhtml",xlink:"http://www.w3.org/1999/xlink",xml:"http://www.w3.org/XML/1998/namespace",xmlns:"http://www.w3.org/2000/xmlns/",math:"http://www.w3.org/1998/Math/MathML"},ch=/%COMP%/g;var Fx="%COMP%",TT=`_nghost-${Fx}`,kT=`_ngcontent-${Fx}`,AT=!0,RT=new _("",{factory:()=>AT}),OT=new _("");function FT(e){return kT.replace(ch,e)}function PT(e){return TT.replace(ch,e)}function Px(e,n){return n.map(t=>t.replace(ch,e))}var dh=(()=>{class e{eventManager;sharedStylesHost;appId;removeStylesOnCompDestroy;doc;ngZone;nonce;tracingService;rendererByCompId=new Map;defaultRenderer;cssVarNamespace;constructor(t,i,r,o,a,s,l=null,c=null,d=null){this.eventManager=t,this.sharedStylesHost=i,this.appId=r,this.removeStylesOnCompDestroy=o,this.doc=a,this.ngZone=s,this.nonce=l,this.tracingService=c,this.cssVarNamespace=d??"",this.defaultRenderer=new ss(t,a,s,this.tracingService,this.cssVarNamespace)}createRenderer(t,i){if(!t||!i)return this.defaultRenderer;let r=this.getOrCreateRenderer(t,i);return r instanceof id?r.applyToHost(t):r instanceof ls&&r.applyStyles(),r}getOrCreateRenderer(t,i){let r=this.rendererByCompId,o=r.get(i.id);if(!o){let a=this.doc,s=this.ngZone,l=this.eventManager,c=this.sharedStylesHost,d=this.removeStylesOnCompDestroy,m=this.tracingService;switch(i.encapsulation){case xn.Emulated:o=new id(l,c,i,this.appId,d,a,s,m,this.cssVarNamespace);break;case xn.ShadowDom:return new nd(l,t,i,a,s,this.nonce,m,this.cssVarNamespace,c);case xn.ExperimentalIsolatedShadowDom:return new nd(l,t,i,a,s,this.nonce,m,this.cssVarNamespace);default:o=new ls(l,c,i,d,a,s,m,this.cssVarNamespace);break}r.set(i.id,o)}return o}ngOnDestroy(){this.rendererByCompId.clear()}componentReplaced(t){this.rendererByCompId.delete(t)}static \u0275fac=function(i){return new(i||e)(F(sh),F(Sr),F(br),F(RT),F(se),F(q),F(ki),F(si,8),F(OT,8))};static \u0275prov=oe({token:e,factory:e.\u0275fac})}return e})(),ss=class{eventManager;doc;ngZone;tracingService;cssVarNamespace;data=Object.create(null);throwOnSyntheticProps=!0;constructor(n,t,i,r,o=""){this.eventManager=n,this.doc=t,this.ngZone=i,this.tracingService=r,this.cssVarNamespace=o}destroy(){}destroyNode=null;createElement(n,t){return t?this.doc.createElementNS(oh[t]||t,n):this.doc.createElement(n)}createComment(n){return this.doc.createComment(n)}createText(n){return this.doc.createTextNode(n)}appendChild(n,t){(Ox(n)?n.content:n).appendChild(t)}insertBefore(n,t,i){if(n){let r=Ox(n)?n.content:n;try{r.insertBefore(t,i)}catch(o){throw i!=null&&i.parentNode!==r?new E(-5106,!1):o}}}removeChild(n,t){t.remove()}selectRootElement(n,t){let i=typeof n=="string"?this.doc.querySelector(n):n;if(!i)throw new E(-5104,!1);return t||(i.textContent=""),i}parentNode(n){return n.parentNode}nextSibling(n){return n.nextSibling}setAttribute(n,t,i,r){if(r){t=r+":"+t;let o=oh[r];o?n.setAttributeNS(o,t,i):n.setAttribute(t,i)}else n.setAttribute(t,i)}removeAttribute(n,t,i){if(i){let r=oh[i];r?n.removeAttributeNS(r,t):n.removeAttribute(`${i}:${t}`)}else n.removeAttribute(t)}addClass(n,t){n.classList.add(t)}removeClass(n,t){n.classList.remove(t)}setStyle(n,t,i,r){let o=t.startsWith("--");o&&(t=t.replace("%NS%",this.cssVarNamespace)),o||r&(An.DashCase|An.Important)?n.style.setProperty(t,i,r&An.Important?"important":""):n.style[t]=i}removeStyle(n,t,i){let r=t.startsWith("--");r&&(t=t.replace("%NS%",this.cssVarNamespace)),r||i&An.DashCase?n.style.removeProperty(t):n.style[t]=""}setProperty(n,t,i){n!=null&&(n[t]=i)}setValue(n,t){n.nodeValue=t}listen(n,t,i,r){if(typeof n=="string"&&(n=dn().getGlobalEventTarget(this.doc,n),!n))throw new E(-5102,!1);let o=this.decoratePreventDefault(i);return this.tracingService?.wrapEventListener&&(o=this.tracingService.wrapEventListener(n,t,o)),this.eventManager.addEventListener(n,t,o,r)}decoratePreventDefault(n){return t=>{if(t==="__ngUnwrap__")return n;n(t)===!1&&t.preventDefault()}}};function Ox(e){return e.tagName==="TEMPLATE"&&e.content!==void 0}var nd=class extends ss{hostEl;sharedStylesHost;shadowRoot;constructor(n,t,i,r,o,a,s,l,c){super(n,r,o,s,l),this.hostEl=t,this.sharedStylesHost=c,this.shadowRoot=t.attachShadow({mode:"open"}),this.sharedStylesHost&&this.sharedStylesHost.addHost(this.shadowRoot);let d=i.styles;d=Px(i.id,d).map(p=>p.replace(/%NS%/g,l));for(let p of d){let f=document.createElement("style");a&&f.setAttribute("nonce",a),f.textContent=p,this.shadowRoot.appendChild(f)}let m=i.getExternalStyles?.();if(m)for(let p of m){let f=ah(p,r);a&&f.setAttribute("nonce",a),this.shadowRoot.appendChild(f)}}nodeOrShadowRoot(n){return n===this.hostEl?this.shadowRoot:n}appendChild(n,t){return super.appendChild(this.nodeOrShadowRoot(n),t)}insertBefore(n,t,i){return super.insertBefore(this.nodeOrShadowRoot(n),t,i)}removeChild(n,t){return super.removeChild(null,t)}parentNode(n){return this.nodeOrShadowRoot(super.parentNode(this.nodeOrShadowRoot(n)))}destroy(){this.sharedStylesHost&&this.sharedStylesHost.removeHost(this.shadowRoot)}},ls=class extends ss{sharedStylesHost;removeStylesOnCompDestroy;styles;styleUrls;constructor(n,t,i,r,o,a,s,l,c){super(n,o,a,s,l),this.sharedStylesHost=t,this.removeStylesOnCompDestroy=r;let d=i.styles,m=c?Px(c,d):d;this.styles=m.map(p=>p.replace(/%NS%/g,l)),this.styleUrls=i.getExternalStyles?.(c)}applyStyles(){this.sharedStylesHost.addStyles(this.styles,this.styleUrls)}destroy(){this.removeStylesOnCompDestroy&&up.size===0&&this.sharedStylesHost.removeStyles(this.styles,this.styleUrls)}},id=class extends ls{contentAttr;hostAttr;constructor(n,t,i,r,o,a,s,l,c){let d=r+"-"+i.id;super(n,t,i,o,a,s,l,c,d),this.contentAttr=FT(d),this.hostAttr=PT(d)}applyToHost(n){this.applyStyles(),this.setAttribute(n,this.hostAttr,"")}createElement(n,t){let i=super.createElement(n,t);return super.setAttribute(i,this.contentAttr,""),i}};var od=class e extends rs{supportsDOMEvents=!0;static makeCurrent(){Jp(new e)}onAndCancel(n,t,i,r){return n.addEventListener(t,i,r),()=>{n.removeEventListener(t,i,r)}}dispatchEvent(n,t){n.dispatchEvent(t)}remove(n){n.remove()}createElement(n,t){return t=t||this.getDefaultDocument(),t.createElement(n)}createHtmlDocument(){return document.implementation.createHTMLDocument("fakeTitle")}getDefaultDocument(){return document}isElementNode(n){return n.nodeType===Node.ELEMENT_NODE}isShadowRoot(n){return n instanceof DocumentFragment}getGlobalEventTarget(n,t){return t==="window"?window:t==="document"?n:t==="body"?n.body:null}getBaseHref(n){let t=LT();return t==null?null:jT(t)}resetBaseElement(){cs=null}getUserAgent(){return window.navigator.userAgent}getCookie(n){return os(document.cookie,n)}},cs=null;function LT(){return cs=cs||document.head.querySelector("base"),cs?cs.getAttribute("href"):null}function jT(e){return new URL(e,document.baseURI).pathname}var Lx=["alt","control","meta","shift"],VT={"\b":"Backspace","	":"Tab","\x7F":"Delete","\x1B":"Escape",Del:"Delete",Esc:"Escape",Left:"ArrowLeft",Right:"ArrowRight",Up:"ArrowUp",Down:"ArrowDown",Menu:"ContextMenu",Scroll:"ScrollLock",Win:"OS"},BT={alt:e=>e.altKey,control:e=>e.ctrlKey,meta:e=>e.metaKey,shift:e=>e.shiftKey},jx=(()=>{class e extends as{constructor(t){super(t)}supports(t){return e.parseEventName(t)!=null}addEventListener(t,i,r,o){let a=e.parseEventName(i),s=e.eventCallback(a.fullKey,r,this.manager.getZone());return this.manager.getZone().runOutsideAngular(()=>dn().onAndCancel(t,a.domEventName,s,o))}static parseEventName(t){let i=t.toLowerCase().split("."),r=i.shift();if(i.length===0||!(r==="keydown"||r==="keyup"))return null;let o=e._normalizeKey(i.pop()),a="",s=i.indexOf("code");if(s>-1&&(i.splice(s,1),a="code."),Lx.forEach(c=>{let d=i.indexOf(c);d>-1&&(i.splice(d,1),a+=c+".")}),a+=o,i.length!=0||o.length===0)return null;let l={};return l.domEventName=r,l.fullKey=a,l}static matchEventFullKeyCode(t,i){let r=VT[t.key]||t.key,o="";return i.indexOf("code.")>-1&&(r=t.code,o="code."),r==null||!r?!1:(r=r.toLowerCase(),r===" "?r="space":r==="."&&(r="dot"),Lx.forEach(a=>{if(a!==r){let s=BT[a];s(t)&&(o+=a+".")}}),o+=r,o===i)}static eventCallback(t,i,r){return o=>{e.matchEventFullKeyCode(o,t)&&r.runGuarded(()=>i(o))}}static _normalizeKey(t){return t==="esc"?"escape":t}static \u0275fac=function(i){return new(i||e)(F(se))};static \u0275prov=oe({token:e,factory:e.\u0275fac})}return e})();function uh(e,n,t){return ve(this,null,function*(){let i=v({rootComponent:e},zT(n,t));return Sx(i)})}function zT(e,n){return{platformRef:n?.platformRef,appProviders:[...qT,...e?.providers??[]],platformProviders:GT}}function UT(){od.makeCurrent()}function HT(){return new bt}function $T(){return ep(document),document}var GT=[{provide:vr,useValue:ih},{provide:rc,useValue:UT,multi:!0},{provide:se,useFactory:$T}];var qT=[{provide:Ca,useValue:"root"},{provide:bt,useFactory:HT},{provide:rd,useClass:td,multi:!0},{provide:rd,useClass:jx,multi:!0},dh,{provide:Sr,useClass:lh},{provide:lh,useExisting:Sr},sh,{provide:qt,useExisting:dh},[]];var ci=class e{headers;normalizedNames=new Map;lazyInit;lazyUpdate=null;constructor(n){n?typeof n=="string"?this.lazyInit=()=>{this.headers=new Map,n.split(`
`).forEach(t=>{let i=t.indexOf(":");if(i>0){let r=t.slice(0,i),o=t.slice(i+1).trim();this.addHeaderEntry(r,o)}})}:typeof Headers<"u"&&n instanceof Headers?(this.headers=new Map,n.forEach((t,i)=>{this.addHeaderEntry(i,t)})):this.lazyInit=()=>{this.headers=new Map,Object.entries(n).forEach(([t,i])=>{this.setHeaderEntries(t,i)})}:this.headers=new Map}has(n){return this.init(),this.headers.has(n.toLowerCase())}get(n){this.init();let t=this.headers.get(n.toLowerCase());return t&&t.length>0?t[0]:null}keys(){return this.init(),Array.from(this.normalizedNames.values())}getAll(n){return this.init(),this.headers.get(n.toLowerCase())||null}append(n,t){return this.clone({name:n,value:t,op:"a"})}set(n,t){return this.clone({name:n,value:t,op:"s"})}delete(n,t){return this.clone({name:n,value:t,op:"d"})}maybeSetNormalizedName(n,t){this.normalizedNames.has(t)||this.normalizedNames.set(t,n)}init(){this.lazyInit&&(this.lazyInit instanceof e?this.copyFrom(this.lazyInit):this.lazyInit(),this.lazyInit=null,this.lazyUpdate&&(this.lazyUpdate.forEach(n=>this.applyUpdate(n)),this.lazyUpdate=null))}copyFrom(n){n.init();for(let[t,i]of n.headers.entries())this.headers.set(t,i),this.normalizedNames.set(t,n.normalizedNames.get(t))}clone(n){let t=new e;return t.lazyInit=this.lazyInit&&this.lazyInit instanceof e?this.lazyInit:this,t.lazyUpdate=(this.lazyUpdate||[]).concat([n]),t}applyUpdate(n){let t=n.name.toLowerCase();switch(n.op){case"a":case"s":let i=n.value;if(typeof i=="string"&&(i=[i]),i.length===0)return;this.maybeSetNormalizedName(n.name,t);let r=n.op==="a"?(this.headers.get(t)||[]).slice():[];r.push(...i),this.headers.set(t,r);break;case"d":let o=n.value;if(o===void 0)this.headers.delete(t),this.normalizedNames.delete(t);else{let a=Array.isArray(o)?o:[o],s=this.headers.get(t);if(!s)return;s=s.filter(l=>a.indexOf(l)===-1),s.length===0?(this.headers.delete(t),this.normalizedNames.delete(t)):this.headers.set(t,s)}break}}addHeaderEntry(n,t){let i=n.toLowerCase();this.maybeSetNormalizedName(n,i),this.headers.has(i)?this.headers.get(i).push(t):this.headers.set(i,[t])}setHeaderEntries(n,t){let i=(Array.isArray(t)?t:[t]).map(o=>o.toString()),r=n.toLowerCase();this.headers.set(r,i),this.maybeSetNormalizedName(n,r)}forEach(n){this.init(),Array.from(this.normalizedNames.keys()).forEach(t=>n(this.normalizedNames.get(t),this.headers.get(t)))}};var fh=class{map=new Map;set(n,t){return this.map.set(n,t),this}get(n){return this.map.has(n)||this.map.set(n,n.defaultValue()),this.map.get(n)}delete(n){return this.map.delete(n),this}has(n){return this.map.has(n)}keys(){return this.map.keys()}},ph=class{encodeKey(n){return Vx(n)}encodeValue(n){return Vx(n)}decodeKey(n){return decodeURIComponent(n)}decodeValue(n){return decodeURIComponent(n)}};function WT(e,n){let t=new Map;return e.length>0&&e.replace(/^\?/,"").split("&").forEach(r=>{let o=r.indexOf("="),[a,s]=o==-1?[n.decodeKey(r),""]:[n.decodeKey(r.slice(0,o)),n.decodeValue(r.slice(o+1))],l=t.get(a)||[];l.push(s),t.set(a,l)}),t}var KT=/[&+#]/g;function Vx(e){return encodeURI(e).replace(KT,encodeURIComponent)}function ad(e){return`${e}`}var li=class e{map;encoder;updates=null;cloneFrom=null;constructor(n={}){if(this.encoder=n.encoder||new ph,n.fromString){if(n.fromObject)throw new E(2805,!1);this.map=WT(n.fromString,this.encoder)}else n.fromObject?(this.map=new Map,Object.keys(n.fromObject).forEach(t=>{let i=n.fromObject[t],r=Array.isArray(i)?i.map(ad):[ad(i)];r.length>0&&this.map.set(t,r)})):this.map=null}has(n){return this.init(),this.map.has(n)}get(n){this.init();let t=this.map.get(n);return t?t[0]:null}getAll(n){return this.init(),this.map.get(n)||null}keys(){return this.init(),Array.from(this.map.keys())}append(n,t){return this.clone({param:n,value:t,op:"a"})}appendAll(n){let t=[];return Object.keys(n).forEach(i=>{let r=n[i];Array.isArray(r)?r.forEach(o=>{t.push({param:i,value:o,op:"a"})}):t.push({param:i,value:r,op:"a"})}),this.clone(t)}set(n,t){return this.clone({param:n,value:t,op:"s"})}delete(n,t){return this.clone({param:n,value:t,op:"d"})}toString(){return this.init(),this.keys().map(n=>{let t=this.encoder.encodeKey(n);return this.map.get(n).map(i=>t+"="+this.encoder.encodeValue(i)).join("&")}).filter(n=>n!=="").join("&")}clone(n){let t=new e({encoder:this.encoder});return t.cloneFrom=this.cloneFrom||this,t.updates=(this.updates||[]).concat(n),t}init(){if(this.map===null&&(this.map=new Map),this.cloneFrom!==null){this.cloneFrom.init();for(let[n,t]of this.cloneFrom.map.entries())this.map.set(n,t);this.updates.forEach(n=>{switch(n.op){case"a":case"s":let t=n.op==="a"?(this.map.get(n.param)||[]).slice():[];t.push(ad(n.value)),this.map.set(n.param,t);break;case"d":if(n.value!==void 0){let i=(this.map.get(n.param)||[]).slice(),r=i.indexOf(ad(n.value));r!==-1&&i.splice(r,1),i.length>0?this.map.set(n.param,i):this.map.delete(n.param)}else{this.map.delete(n.param);break}}}),this.cloneFrom=this.updates=null}}};function YT(e){switch(e){case"DELETE":case"GET":case"HEAD":case"OPTIONS":case"JSONP":return!1;default:return!0}}function Bx(e){return typeof ArrayBuffer<"u"&&e instanceof ArrayBuffer}function zx(e){return typeof Blob<"u"&&e instanceof Blob}function Ux(e){return typeof FormData<"u"&&e instanceof FormData}function ZT(e){return typeof URLSearchParams<"u"&&e instanceof URLSearchParams}var mh="Content-Type",Hx="Accept",qx="text/plain",Wx="application/json",QT=`${Wx}, ${qx}, */*`,Mo=class e{url;body=null;headers;context;reportProgress=!1;reportUploadProgress=!1;reportDownloadProgress=!1;withCredentials=!1;credentials;keepalive=!1;cache;priority;mode;redirect;referrer;integrity;referrerPolicy;responseType="json";method;params;urlWithParams;transferCache;timeout;constructor(n,t,i,r){this.url=t,this.method=n.toUpperCase();let o;if(YT(this.method)||r?(this.body=i!==void 0?i:null,o=r):o=i,o){if(this.reportProgress=!!o.reportProgress,this.reportUploadProgress=!!o.reportUploadProgress,this.reportDownloadProgress=!!o.reportDownloadProgress,this.withCredentials=!!o.withCredentials,this.keepalive=!!o.keepalive,o.responseType&&(this.responseType=o.responseType),o.headers&&(this.headers=o.headers),o.context&&(this.context=o.context),o.params&&(this.params=o.params),o.priority&&(this.priority=o.priority),o.cache&&(this.cache=o.cache),o.credentials&&(this.credentials=o.credentials),typeof o.timeout=="number"){if(o.timeout<1||!Number.isInteger(o.timeout))throw new E(2822,"");this.timeout=o.timeout}o.mode&&(this.mode=o.mode),o.redirect&&(this.redirect=o.redirect),o.integrity&&(this.integrity=o.integrity),o.referrer!==void 0&&(this.referrer=o.referrer),o.referrerPolicy&&(this.referrerPolicy=o.referrerPolicy),this.transferCache=o.transferCache}if(this.headers??=new ci,this.context??=new fh,!this.params)this.params=new li,this.urlWithParams=t;else{let a=this.params.toString();if(a.length===0)this.urlWithParams=t;else{let s=t,l="",c=t.indexOf("#");c!==-1&&(l=t.substring(c),s=t.substring(0,c));let d=s.indexOf("?"),m=d===-1?"?":d<s.length-1?"&":"";this.urlWithParams=s+m+a+l}}}serializeBody(){return this.body===null?null:typeof this.body=="string"||Bx(this.body)||zx(this.body)||Ux(this.body)||ZT(this.body)?this.body:this.body instanceof li?this.body.toString():typeof this.body=="object"||typeof this.body=="boolean"||Array.isArray(this.body)?JSON.stringify(this.body):this.body.toString()}detectContentTypeHeader(){return this.body===null||Ux(this.body)?null:zx(this.body)?this.body.type||null:Bx(this.body)?null:typeof this.body=="string"?qx:this.body instanceof li?"application/x-www-form-urlencoded;charset=UTF-8":typeof this.body=="object"||typeof this.body=="number"||typeof this.body=="boolean"?Wx:null}clone(n={}){let t=n.method||this.method,i=n.url||this.url,r=n.responseType||this.responseType,o=n.keepalive??this.keepalive,a=n.priority||this.priority,s=n.cache||this.cache,l=n.mode||this.mode,c=n.redirect||this.redirect,d=n.credentials||this.credentials,m=n.referrer??this.referrer,p=n.integrity||this.integrity,f=n.referrerPolicy||this.referrerPolicy,h=n.transferCache??this.transferCache,g=n.timeout??this.timeout,D=n.body!==void 0?n.body:this.body,P=n.withCredentials??this.withCredentials,w=n.reportProgress??this.reportProgress,R=n.reportUploadProgress??this.reportUploadProgress,I=n.reportDownloadProgress??this.reportDownloadProgress,O=n.headers||this.headers,Fe=n.params||this.params,jt=n.context??this.context;return n.setHeaders!==void 0&&(O=Object.keys(n.setHeaders).reduce((Tt,Vt)=>Tt.set(Vt,n.setHeaders[Vt]),O)),n.setParams&&(Fe=Object.keys(n.setParams).reduce((Tt,Vt)=>Tt.set(Vt,n.setParams[Vt]),Fe)),new e(t,i,D,{params:Fe,headers:O,context:jt,reportProgress:w,reportUploadProgress:R,reportDownloadProgress:I,responseType:r,withCredentials:P,transferCache:h,keepalive:o,cache:s,priority:a,timeout:g,mode:l,redirect:c,credentials:d,referrer:m,integrity:p,referrerPolicy:f})}},Mr=(function(e){return e[e.Sent=0]="Sent",e[e.UploadProgress=1]="UploadProgress",e[e.ResponseHeader=2]="ResponseHeader",e[e.DownloadProgress=3]="DownloadProgress",e[e.Response=4]="Response",e[e.User=5]="User",e})(Mr||{}),ds=class{headers;status;statusText;url;ok;type;redirected;responseType;constructor(n,t=200,i="OK"){this.headers=n.headers||new ci,this.status=n.status!==void 0?n.status:t,this.statusText=n.statusText||i,this.url=n.url||null,this.redirected=n.redirected,this.responseType=n.responseType,this.ok=this.status>=200&&this.status<300}},hh=class e extends ds{constructor(n={}){super(n)}type=Mr.ResponseHeader;clone(n={}){return new e({headers:n.headers||this.headers,status:n.status!==void 0?n.status:this.status,statusText:n.statusText||this.statusText,url:n.url||this.url||void 0})}},us=class e extends ds{body;constructor(n={}){super(n),this.body=n.body!==void 0?n.body:null}type=Mr.Response;clone(n={}){return new e({body:n.body!==void 0?n.body:this.body,headers:n.headers||this.headers,status:n.status!==void 0?n.status:this.status,statusText:n.statusText||this.statusText,url:n.url||this.url||void 0,redirected:n.redirected??this.redirected,responseType:n.responseType??this.responseType})}},Ir=class extends ds{name="HttpErrorResponse";message;error;ok=!1;constructor(n){super(n,0,"Unknown Error"),this.status>=200&&this.status<300?this.message=`Http failure during parsing for ${n.url||"(unknown url)"}`:this.message=`Http failure response for ${n.url||"(unknown url)"}: ${n.status} ${n.statusText}`,this.error=n.error||null}},XT=200;var JT=/^\)\]\}',?\n/,I6=1024*1024,ek=new _("",{factory:()=>null}),tk=(()=>{class e{fetchImpl=u(gh,{optional:!0})?.fetch??((...t)=>globalThis.fetch(...t));ngZone=u(q);destroyRef=u(Xe);maxResponseSize=u(ek);handle(t){return new Y(i=>{if(this.destroyRef.destroyed){i.unsubscribe();return}let r=new AbortController,o=!1,a={next:c=>{this.destroyRef.destroyed||(c.type===Mr.Response&&(o=!0),i.next(c))},error:c=>{this.destroyRef.destroyed||(o=!0,i.error(c))},complete:()=>{this.destroyRef.destroyed||(o=!0,i.complete())}},s=this.destroyRef.onDestroy(()=>{i.unsubscribe()});this.doRequest(t,r.signal,a).then(bh,c=>a.error(new Ir({error:c})));let l;return t.timeout&&(l=this.ngZone.runOutsideAngular(()=>setTimeout(()=>{r.signal.aborted||r.abort(new DOMException("signal timed out","TimeoutError"))},t.timeout))),()=>{s(),l!==void 0&&clearTimeout(l),!o&&!r.signal.aborted&&r.abort()}})}doRequest(t,i,r){return ve(this,null,function*(){let o=this.createRequestInit(t),a;try{let D=this.ngZone.runOutsideAngular(()=>this.fetchImpl(t.urlWithParams,v({signal:i},o)));nk(D),r.next({type:Mr.Sent}),a=yield D}catch(D){r.error(new Ir({error:D,status:D.status??0,statusText:D.statusText,url:t.urlWithParams,headers:D.headers}));return}if(this.destroyRef.destroyed){yield a.body?.cancel();return}let s=new ci(a.headers),l=a.statusText,c=a.url||t.urlWithParams,d=a.status,m=null,p=t.reportProgress||t.reportDownloadProgress;if(p&&r.next(new hh({headers:s,status:d,statusText:l,url:c})),a.body){let D=a.headers.get(mh)??"",P=a.headers.get("content-length"),w=P!==null?Number(P):NaN;this.maxResponseSize!==null&&Number.isFinite(w)&&w>this.maxResponseSize&&(yield a.body.cancel(),$x(this.maxResponseSize));let R=[],I=a.body.getReader(),O=0,Fe,jt,Tt=typeof Zone<"u"&&Zone.current,Vt=!1;if(yield this.ngZone.runOutsideAngular(()=>ve(this,null,function*(){for(;;){if(this.destroyRef.destroyed){yield I.cancel(),Vt=!0;break}let{done:Se,value:S}=yield I.read();if(this.destroyRef.destroyed){Se||(yield I.cancel()),Vt=!0;break}if(Se)break;if(R.push(S),O+=S.length,this.maxResponseSize!==null&&O>this.maxResponseSize&&(yield I.cancel(),$x(this.maxResponseSize)),p){jt=t.responseType==="text"?(jt??"")+(Fe??=Gx(D)).decode(S,{stream:!0}):void 0;let Ie=()=>r.next({type:Mr.DownloadProgress,total:Number.isFinite(w)?w:void 0,loaded:O,partialText:jt});Tt?Tt.run(Ie):Ie()}}})),Vt)return;let ee=this.concatChunks(R,O);try{m=this.parseBody(t,ee,D,d)}catch(Se){r.error(new Ir({error:Se,headers:new ci(a.headers),status:a.status,statusText:a.statusText,url:a.url||t.urlWithParams}));return}}d===0&&(d=m?XT:0);let f=d>=200&&d<300,h=a.redirected,g=a.type;f?(r.next(new us({body:m,headers:s,status:d,statusText:l,url:c,redirected:h,responseType:g})),r.complete()):r.error(new Ir({error:m,headers:s,status:d,statusText:l,url:c,redirected:h,responseType:g}))})}parseBody(t,i,r,o){switch(t.responseType){case"json":let a=new TextDecoder().decode(i).replace(JT,"");if(a==="")return null;try{return JSON.parse(a)}catch(s){if(o<200||o>=300)return a;throw s}case"text":return Gx(r).decode(i);case"blob":return new Blob([i],{type:r});case"arraybuffer":return i.buffer}}createRequestInit(t){if(t.reportUploadProgress)throw new E(2824,!1);let i={},r;if(r=t.credentials,t.withCredentials&&(r="include"),t.headers.forEach((o,a)=>i[o]=a.join(",")),t.headers.has(Hx)||(i[Hx]=QT),!t.headers.has(mh)){let o=t.detectContentTypeHeader();o!==null&&(i[mh]=o)}return{body:t.serializeBody(),method:t.method,headers:i,credentials:r,keepalive:t.keepalive,cache:t.cache,priority:t.priority,mode:t.mode,redirect:t.redirect,referrer:t.referrer,integrity:t.integrity,referrerPolicy:t.referrerPolicy}}concatChunks(t,i){let r=new Uint8Array(i),o=0;for(let a of t)r.set(a,o),o+=a.length;return r}static \u0275fac=function(i){return new(i||e)};static \u0275prov=T({token:e,factory:e.\u0275fac})}return e})(),gh=class{};function bh(){}function nk(e){e.then(bh,bh)}function $x(e){throw new E(-2825,!1)}var ik=/charset=\s*["']?([^;"'\s]+)["']?/i;function Gx(e){let n=e.match(ik);if(n!==null)try{return new TextDecoder(n[1])}catch(t){}return new TextDecoder}var rk=new _("",{factory:()=>!0}),ok="XSRF-TOKEN",ak=new _("",{factory:()=>ok}),sk="X-XSRF-TOKEN",lk=new _("",{factory:()=>sk}),ck=(()=>{class e{cookieName=u(ak);doc=u(se);lastCookieString="";lastToken=null;parseCount=0;getToken(){let t=this.doc.cookie||"";return t!==this.lastCookieString&&(this.parseCount++,this.lastToken=os(t,this.cookieName),this.lastCookieString=t),this.lastToken}static \u0275fac=function(i){return new(i||e)};static \u0275prov=T({token:e,factory:e.\u0275fac})}return e})(),dk=(()=>{class e{static \u0275fac=function(i){return new(i||e)};static \u0275prov=oe({token:e,factory:function(i){let r=null;return i?r=new(i||e):r=F(ck),r},providedIn:"root"})}return e})();function uk(e,n){if(!u(rk)||e.method==="GET"||e.method==="HEAD"||e.method==="QUERY")return n(e);try{let r=u(Er).href,{origin:o}=new URL(r),{origin:a}=new URL(e.url,o);if(o!==a)return n(e)}catch(r){return n(e)}let t=u(dk).getToken(),i=u(lk);return t!=null&&!e.headers.has(i)&&(e=e.clone({headers:e.headers.set(i,t)})),n(e)}function mk(e,n){return n(e)}function fk(e,n,t){return(i,r)=>it(t,()=>n(i,o=>e(o,r)))}var pk=new _("",{factory:()=>[uk]}),Kx=new _(""),hk=new _("",{factory:()=>!0});var gk=(()=>{class e{static \u0275fac=function(i){return new(i||e)};static \u0275prov=oe({token:e,factory:function(i){let r=null;return i?r=new(i||e):r=F(tk),r},providedIn:"root"})}return e})();var bk=(()=>{class e{backend;injector;chain=null;pendingTasks=u(Oa);contributeToStability=u(hk);destroyRef=u(Xe);constructor(t,i){this.backend=t,this.injector=i}handle(t){if(this.chain===null){let r=this.injector.get(Yx,null,{skipSelf:!0}),o=r!==null&&this.backend===r,a=this.injector.get(Kx,[],o?{self:!0}:void 0),s=Array.from(new Set([...this.injector.get(pk),...a]));this.chain=s.reduceRight((l,c)=>fk(l,c,this.injector),mk)}let i=this.chain;if(this.contributeToStability&&!this.destroyRef.destroyed){let r=this.pendingTasks.add(),o=this.destroyRef.onDestroy(r),a=()=>{o(),r()};try{return ne(()=>i(t,s=>this.backend.handle(s))).pipe(or(a))}catch(s){throw a(),s}}else return ne(()=>i(t,r=>this.backend.handle(r)))}static \u0275fac=function(i){return new(i||e)(F(gk),F(Ge))};static \u0275prov=oe({token:e,factory:e.\u0275fac,providedIn:"root"})}return e})(),Yx=(()=>{class e{static \u0275fac=function(i){return new(i||e)};static \u0275prov=oe({token:e,factory:function(i){let r=null;return i?r=new(i||e):r=F(bk),r},providedIn:"root"})}return e})();function sd(e,n){return v({body:n},e)}var vh=(()=>{class e{handler;constructor(t){this.handler=t}request(t,i,r={}){let o;if(t instanceof Mo)o=t;else{let l;r.headers instanceof ci?l=r.headers:l=new ci(r.headers);let c;r.params&&(r.params instanceof li?c=r.params:c=new li({fromObject:r.params})),o=new Mo(t,i,r.body!==void 0?r.body:null,{headers:l,context:r.context,params:c,reportProgress:r.reportProgress,reportUploadProgress:r.reportUploadProgress,reportDownloadProgress:r.reportDownloadProgress,responseType:r.responseType||"json",withCredentials:r.withCredentials,transferCache:r.transferCache,keepalive:r.keepalive,priority:r.priority,cache:r.cache,mode:r.mode,redirect:r.redirect,credentials:r.credentials,referrer:r.referrer,referrerPolicy:r.referrerPolicy,integrity:r.integrity,timeout:r.timeout})}let a=H(o).pipe(Xr(l=>this.handler.handle(l)));if(t instanceof Mo||r.observe==="events")return a;let s=a.pipe(Ae(l=>l instanceof us));switch(r.observe||"body"){case"body":switch(o.responseType){case"arraybuffer":return s.pipe(z(l=>{if(l.body!==null&&!(l.body instanceof ArrayBuffer))throw new E(2806,!1);return l.body}));case"blob":return s.pipe(z(l=>{if(l.body!==null&&!(l.body instanceof Blob))throw new E(2807,!1);return l.body}));case"text":return s.pipe(z(l=>{if(l.body!==null&&typeof l.body!="string")throw new E(2808,!1);return l.body}));default:return s.pipe(z(l=>l.body))}case"response":return s;default:throw new E(2809,!1)}}delete(t,i={}){return this.request("DELETE",t,i)}get(t,i={}){return this.request("GET",t,i)}head(t,i={}){return this.request("HEAD",t,i)}jsonp(t,i){return this.request("JSONP",t,{params:new li().append(i,"JSONP_CALLBACK"),observe:"body",responseType:"json"})}options(t,i={}){return this.request("OPTIONS",t,i)}patch(t,i,r={}){return this.request("PATCH",t,sd(r,i))}post(t,i,r={}){return this.request("POST",t,sd(r,i))}query(t,i,r={}){return this.request("QUERY",t,sd(r,i))}put(t,i,r={}){return this.request("PUT",t,sd(r,i))}static \u0275fac=function(i){return new(i||e)(F(Yx))};static \u0275prov=oe({token:e,factory:e.\u0275fac,providedIn:"root"})}return e})();var Zx=(()=>{class e{_doc;constructor(t){this._doc=t}getTitle(){return this._doc.title}setTitle(t){this._doc.title=t||""}static \u0275fac=function(i){return new(i||e)(F(se))};static \u0275prov=oe({token:e,factory:e.\u0275fac,providedIn:"root"})}return e})();var yh=(()=>{class e{static \u0275fac=function(i){return new(i||e)};static \u0275prov=oe({token:e,factory:function(i){let r=null;return i?r=new(i||e):r=F(vk),r},providedIn:"root"})}return e})(),vk=(()=>{class e extends yh{_doc=u(se);sanitize(t,i){if(i==null)return null;switch(t){case Me.NONE:return i;case Me.HTML:return oi(i,"HTML")?Gt(i):sp(this._doc,String(i)).toString();case Me.STYLE:return oi(i,"Style")?Gt(i):i;case Me.SCRIPT:if(oi(i,"Script"))return Gt(i);throw new E(5200,!1);case Me.URL:return oi(i,"URL")?Gt(i):Ga(String(i));case Me.RESOURCE_URL:if(oi(i,"ResourceURL"))return Gt(i);throw new E(-5201,!1);default:throw new E(5202,!1)}}bypassSecurityTrustHtml(t){return np(t)}bypassSecurityTrustStyle(t){return ip(t)}bypassSecurityTrustScript(t){return rp(t)}bypassSecurityTrustUrl(t){return op(t)}bypassSecurityTrustResourceUrl(t){return ap(t)}static \u0275fac=function(i){return new(i||e)};static \u0275prov=T({token:e,factory:e.\u0275fac})}return e})();var J="primary",Cs=Symbol("RouteTitle"),Eh=class{params;constructor(n){this.params=n||{}}has(n){return Object.hasOwn(this.params,n)}get(n){if(this.has(n)){let t=this.params[n];return Array.isArray(t)?t[0]:t}return null}getAll(n){if(this.has(n)){let t=this.params[n];return Array.isArray(t)?t:[t]}return[]}get keys(){return Object.keys(this.params)}};function Tr(e){return new Eh(e)}function _h(e,n,t){for(let i=0;i<e.length;i++){let r=e[i],o=n[i];if(r[0]===":")t[r.substring(1)]=o;else if(r!==o.path)return!1}return!0}function rw(e,n,t){let i=t.path.split("/"),r=i.indexOf("**");if(r===-1){if(i.length>e.length||t.pathMatch==="full"&&(n.hasChildren()||i.length<e.length))return null;let l={},c=e.slice(0,i.length);return _h(i,c,l)?{consumed:c,posParams:l}:null}if(r!==i.lastIndexOf("**"))return null;let o=i.slice(0,r),a=i.slice(r+1);if(o.length+a.length>e.length||t.pathMatch==="full"&&n.hasChildren()&&t.path!=="**")return null;let s={};return!_h(o,e.slice(0,o.length),s)||!_h(a,e.slice(e.length-a.length),s)?null:{consumed:e,posParams:s}}function fd(e){return new Promise((n,t)=>{e.pipe(Kn()).subscribe({next:i=>n(i),error:i=>t(i)})})}function _k(e,n){if(e.length!==n.length)return!1;for(let t=0;t<e.length;++t)if(!Bn(e[t],n[t]))return!1;return!0}function Bn(e,n){let t=e?Dh(e):void 0,i=n?Dh(n):void 0;if(!t||!i||t.length!=i.length)return!1;let r;for(let o=0;o<t.length;o++)if(r=t[o],!ow(e[r],n[r]))return!1;return!0}function Dh(e){return[...Object.keys(e),...Object.getOwnPropertySymbols(e)]}function ow(e,n){if(Array.isArray(e)&&Array.isArray(n)){if(e.length!==n.length)return!1;let t=[...e].sort(),i=[...n].sort();return t.every((r,o)=>i[o]===r)}else return e===n}function xk(e){return e.length>0?e[e.length-1]:null}function Es(e){return Cl(e)?e:On(e)?Ve(Promise.resolve(e)):H(e)}function aw(e){return Cl(e)?fd(e):Promise.resolve(e)}var wk={exact:cw,subset:dw},sw={exact:Sk,subset:Ck,ignored:()=>!0},lw={paths:"exact",fragment:"ignored",matrixParams:"ignored",queryParams:"exact"},pd={paths:"subset",fragment:"ignored",matrixParams:"ignored",queryParams:"subset"};function Ih(e,n,t){let i=v(v({},pd),t||{});return wk[i.paths](e.root,n.root,i.matrixParams)&&sw[i.queryParams](e.queryParams,n.queryParams)&&!(i.fragment==="exact"&&e.fragment!==n.fragment)}function Sk(e,n){return Bn(e,n)}function cw(e,n,t){if(!Nr(e.segments,n.segments)||!dd(e.segments,n.segments,t)||e.numberOfChildren!==n.numberOfChildren)return!1;for(let i in n.children)if(!e.children[i]||!cw(e.children[i],n.children[i],t))return!1;return!0}function Ck(e,n){return Object.keys(n).length<=Object.keys(e).length&&Object.keys(n).every(t=>ow(e[t],n[t]))}function dw(e,n,t){return uw(e,n,n.segments,t)}function uw(e,n,t,i){if(e.segments.length>t.length){let r=e.segments.slice(0,t.length);return!(!Nr(r,t)||n.hasChildren()||!dd(r,t,i))}else if(e.segments.length===t.length){if(!Nr(e.segments,t)||!dd(e.segments,t,i))return!1;for(let r in n.children)if(!e.children[r]||!dw(e.children[r],n.children[r],i))return!1;return!0}else{let r=t.slice(0,e.segments.length),o=t.slice(e.segments.length);return!Nr(e.segments,r)||!dd(e.segments,r,i)||!e.children[J]?!1:uw(e.children[J],n,o,i)}}function dd(e,n,t){return n.every((i,r)=>sw[t](e[r].parameters,i.parameters))}var Yt=class{root;queryParams;fragment;_queryParamMap;constructor(n=new De([],{}),t={},i=null){this.root=n,this.queryParams=t,this.fragment=i}get queryParamMap(){return this._queryParamMap??=Tr(this.queryParams),this._queryParamMap}toString(){return Mk.serialize(this)}},De=class{segments;children;parent=null;constructor(n,t){this.segments=n,this.children=t,Object.values(t).forEach(i=>i.parent=this)}hasChildren(){return this.numberOfChildren>0}get numberOfChildren(){return Object.keys(this.children).length}toString(){return ud(this)}},Bi=class{path;parameters;_parameterMap;constructor(n,t){this.path=n,this.parameters=t}get parameterMap(){return this._parameterMap??=Tr(this.parameters),this._parameterMap}toString(){return fw(this)}};function Ek(e,n){return Nr(e,n)&&e.every((t,i)=>Bn(t.parameters,n[i].parameters))}function Nr(e,n){return e.length!==n.length?!1:e.every((t,i)=>t.path===n[i].path)}function Dk(e,n){let t=[];return Object.entries(e.children).forEach(([i,r])=>{i===J&&(t=t.concat(n(r,i)))}),Object.entries(e.children).forEach(([i,r])=>{i!==J&&(t=t.concat(n(r,i)))}),t}var Lo=(()=>{class e{static \u0275fac=function(i){return new(i||e)};static \u0275prov=T({token:e,factory:()=>new zi})}return e})(),zi=class{parse(n){let t=new Nh(n);return new Yt(t.parseRootSegment(),t.parseQueryParams(),t.parseFragment())}serialize(n){let t=`/${No(n.root,!0)}`;Ik(t)&&(t="/");let i=Ak(n.queryParams),r=typeof n.fragment=="string"?`#${Tk(n.fragment)}`:"";return`${t}${i}${r}`}},Qx="http://fake";function Ik(e){try{let n=new URL(e,Qx);return n.origin!==Qx||n.pathname.startsWith("//")}catch(n){return!0}}var Mk=new zi;function ud(e){return e.segments.map(n=>fw(n)).join("/")}function No(e,n){if(!e.hasChildren())return ud(e);if(n){let t=e.children[J]?No(e.children[J],!1):"",i=[];return Object.entries(e.children).forEach(([r,o])=>{r!==J&&i.push(`${r}:${No(o,!1)}`)}),i.length>0?`${t}(${i.join("//")})`:t}else{if(Object.keys(e.children).length===1&&e.children[J]!=null)return`${ud(e)}/${No(e.children[J],!1)}`;let t=Dk(e,(i,r)=>r===J?[Nk(No(e.children[J],!1))]:[`${r}:${No(i,!1)}`]);return`${ud(e)}/(${t.join("//")})`}}function Nk(e){return e.replace(pw,n=>n.replace(/:/g,"%3A"))}function mw(e){return encodeURIComponent(e).replace(/%40/g,"@").replace(/%3A/gi,":").replace(/%24/g,"$").replace(/%2C/gi,",")}function ld(e){return mw(e).replace(/%3B/gi,";")}function Tk(e){return encodeURI(e)}function Mh(e){return mw(e).replace(/\(/g,"%28").replace(/\)/g,"%29").replace(/%26/gi,"&")}function md(e){return decodeURIComponent(e)}function Xx(e){return md(e.replace(/\+/g,"%20"))}function fw(e){return`${Mh(e.path)}${kk(e.parameters)}`}function kk(e){return Object.entries(e).map(([n,t])=>`;${Mh(n)}=${Mh(t)}`).join("")}function Ak(e){let n=Object.entries(e).map(([t,i])=>Array.isArray(i)?i.map(r=>`${ld(t)}=${ld(r)}`).join("&"):`${ld(t)}=${ld(i)}`).filter(t=>t);return n.length?`?${n.join("&")}`:""}var xh=1073741824;function hd(e,n,t){Number(n)>=32&&!Object.hasOwn(e,xh)&&(e[xh]=t,delete e[xh]),e[n]=t}var pw=/^[^\/()?;#]+/;function wh(e){let n=e.match(pw);return n?n[0]:""}var Rk=/^[^\/()?;=#]+/;function Ok(e){let n=e.match(Rk);return n?n[0]:""}var Fk=/^[^=?&#]+/;function Pk(e){let n=e.match(Fk);return n?n[0]:""}var Lk=/^[^&#]+/;function jk(e){let n=e.match(Lk);return n?n[0]:""}var Nh=class{url;remaining;constructor(n){this.url=n,this.remaining=n}parseRootSegment(){for(;this.consumeOptional("/"););return this.remaining===""||this.peekStartsWith("?")||this.peekStartsWith("#")?new De([],{}):new De([],this.parseChildren())}parseQueryParams(){let n={};if(this.consumeOptional("?"))do this.parseQueryParam(n);while(this.consumeOptional("&"));return n}parseFragment(){return this.consumeOptional("#")?decodeURIComponent(this.remaining):null}parseChildren(n=0){if(n>50)throw new E(4010,!1);if(this.remaining==="")return{};this.consumeOptional("/");let t=[];for(this.peekStartsWith("(")||t.push(this.parseSegment());this.peekStartsWith("/")&&!this.peekStartsWith("//")&&!this.peekStartsWith("/(");)this.capture("/"),t.push(this.parseSegment());let i={};this.peekStartsWith("/(")&&(this.capture("/"),i=this.parseParens(!0,n));let r={};return this.peekStartsWith("(")&&(r=this.parseParens(!1,n)),(t.length>0||Object.keys(i).length>0)&&(r[J]=new De(t,i)),r}parseSegment(){let n=wh(this.remaining);if(n===""&&this.peekStartsWith(";"))throw new E(4009,!1);return this.capture(n),new Bi(md(n),this.parseMatrixParams())}parseMatrixParams(){let n={};for(;this.consumeOptional(";");)this.parseParam(n);return n}parseParam(n){let t=Ok(this.remaining);if(!t)return;this.capture(t);let i="";if(this.consumeOptional("=")){let r=wh(this.remaining);r&&(i=r,this.capture(i))}hd(n,md(t),md(i))}parseQueryParam(n){let t=Pk(this.remaining);if(!t)return;this.capture(t);let i="";if(this.consumeOptional("=")){let a=jk(this.remaining);a&&(i=a,this.capture(i))}let r=Xx(t),o=Xx(i);if(Object.hasOwn(n,r)){let a=n[r];Array.isArray(a)||(a=[a],n[r]=a),a.push(o)}else n[r]=o}parseParens(n,t){let i=Object.create(null);for(this.capture("(");!this.consumeOptional(")")&&this.remaining.length>0;){let r=wh(this.remaining),o=this.remaining[r.length];if(o!=="/"&&o!==")"&&o!==";")throw new E(4010,!1);let a;r.indexOf(":")>-1?(a=r.slice(0,r.indexOf(":")),this.capture(a),this.capture(":")):n&&(a=J);let s=this.parseChildren(t+1),l=Object.keys(s).length===1&&s[J]?s[J]:new De([],s);hd(i,a??J,l),this.consumeOptional("//")}return i}peekStartsWith(n){return this.remaining.startsWith(n)}consumeOptional(n){return this.peekStartsWith(n)?(this.remaining=this.remaining.substring(n.length),!0):!1}capture(n){if(!this.consumeOptional(n))throw new E(4011,!1)}};function hw(e){return e.segments.length>0?new De([],{[J]:e}):e}function gw(e){let n=Object.create(null);for(let[i,r]of Object.entries(e.children)){let o=gw(r);if(i===J&&o.segments.length===0&&o.hasChildren())for(let[a,s]of Object.entries(o.children))hd(n,a,s);else(o.segments.length>0||o.hasChildren())&&hd(n,i,o)}let t=new De(e.segments,n);return Vk(t)}function Vk(e){if(e.numberOfChildren===1&&e.children[J]){let n=e.children[J];return new De(e.segments.concat(n.segments),n.children)}return e}function Ui(e){return e instanceof Yt}function bw(e,n,t=null,i=null,r=new zi){let o=vw(e);return yw(o,n,t,i,r)}function vw(e){let n;function t(o){let a={};for(let l of o.children){let c=t(l);a[l.outlet]=c}let s=new De(o.url,a);return o===e&&(n=s),s}let i=t(e.root),r=hw(i);return n??r}function yw(e,n,t,i,r){let o=e;for(;o.parent;)o=o.parent;if(n.length===0)return Sh(o,o,o,t,i,r);let a=Bk(n);if(a.toRoot())return Sh(o,o,new De([],{}),t,i,r);let s=zk(a,o,e),l=s.processChildren?fs(s.segmentGroup,s.index,a.commands):xw(s.segmentGroup,s.index,a.commands);return Sh(o,s.segmentGroup,l,t,i,r)}function gd(e){return typeof e=="object"&&e!=null&&!e.outlets&&!e.segmentPath}function bs(e){return typeof e=="object"&&e!=null&&e.outlets}function Jx(e,n,t){e||="\u0275";let i=new Yt;return i.queryParams={[e]:n},t.parse(t.serialize(i)).queryParams[e]}function Sh(e,n,t,i,r,o){let a={};for(let[c,d]of Object.entries(i??{}))d!=null&&(a[c]=Array.isArray(d)?d.map(m=>Jx(c,m,o)):Jx(c,d,o));let s;e===n?s=t:s=_w(e,n,t);let l=hw(gw(s));return new Yt(l,a,r)}function _w(e,n,t){let i=Object.create(null);return Object.entries(e.children).forEach(([r,o])=>{o===n?i[r]=t:i[r]=_w(o,n,t)}),new De(e.segments,i)}var bd=class{isAbsolute;numberOfDoubleDots;commands;constructor(n,t,i){if(this.isAbsolute=n,this.numberOfDoubleDots=t,this.commands=i,n&&i.length>0&&gd(i[0]))throw new E(4003,!1);let r=i.find(bs);if(r&&r!==xk(i))throw new E(4004,!1)}toRoot(){return this.isAbsolute&&this.commands.length===1&&this.commands[0]=="/"}};function Bk(e){if(typeof e[0]=="string"&&e.length===1&&e[0]==="/")return new bd(!0,0,e);let n=0,t=!1,i=e.reduce((r,o,a)=>{if(typeof o=="object"&&o!=null){if(o.outlets){let s={};return Object.entries(o.outlets).forEach(([l,c])=>{s[l]=typeof c=="string"?c.split("/"):c}),[...r,{outlets:s}]}if(o.segmentPath)return[...r,o.segmentPath]}return typeof o!="string"?[...r,o]:a===0?(o.split("/").forEach((s,l)=>{l==0&&s==="."||(l==0&&s===""?t=!0:s===".."?n++:s!=""&&r.push(s))}),r):[...r,o]},[]);return new bd(t,n,i)}var ko=class{segmentGroup;processChildren;index;constructor(n,t,i){this.segmentGroup=n,this.processChildren=t,this.index=i}};function zk(e,n,t){if(e.isAbsolute)return new ko(n,!0,0);if(!t)return new ko(n,!1,NaN);if(t.parent===null)return new ko(t,!0,0);let i=gd(e.commands[0])?0:1,r=t.segments.length-1+i;return Uk(t,r,e.numberOfDoubleDots)}function Uk(e,n,t){let i=e,r=n,o=t;for(;o>r;){if(o-=r,i=i.parent,!i)throw new E(4005,!1);r=i.segments.length}return new ko(i,!1,r-o)}function Hk(e){return bs(e[0])?e[0].outlets:{[J]:e}}function xw(e,n,t){if(e??=new De([],{}),e.segments.length===0&&e.hasChildren())return fs(e,n,t);let i=$k(e,n,t),r=t.slice(i.commandIndex);if(i.match&&i.pathIndex<e.segments.length){let o=new De(e.segments.slice(0,i.pathIndex),{});return o.children[J]=new De(e.segments.slice(i.pathIndex),e.children),fs(o,0,r)}else return i.match&&r.length===0?new De(e.segments,{}):i.match&&!e.hasChildren()?Th(e,n,t):i.match?fs(e,0,r):Th(e,n,t)}function fs(e,n,t){if(t.length===0)return new De(e.segments,{});{let i=Hk(t),r=Object.create(null);if(Object.keys(i).some(o=>o!==J)&&e.children[J]&&e.numberOfChildren===1&&e.children[J].segments.length===0){let o=fs(e.children[J],n,t);return new De(e.segments,o.children)}return Object.entries(i).forEach(([o,a])=>{typeof a=="string"&&(a=[a]),a!==null&&(r[o]=xw(e.children[o],n,a))}),Object.entries(e.children).forEach(([o,a])=>{i[o]===void 0&&(r[o]=a)}),new De(e.segments,r)}}function $k(e,n,t){let i=0,r=n,o={match:!1,pathIndex:0,commandIndex:0};for(;r<e.segments.length;){if(i>=t.length)return o;let a=e.segments[r],s=t[i];if(bs(s))break;let l=`${s}`,c=i<t.length-1?t[i+1]:null;if(r>0&&l===void 0)break;if(l&&c&&typeof c=="object"&&c.outlets===void 0){if(!tw(l,c,a))return o;i+=2}else{if(!tw(l,{},a))return o;i++}r++}return{match:!0,pathIndex:r,commandIndex:i}}function Th(e,n,t){let i=e.segments.slice(0,n),r=0;for(;r<t.length;){let o=t[r];if(bs(o)){let l=Gk(o.outlets);return new De(i,l)}if(r===0&&gd(t[0])){let l=e.segments[n];i.push(new Bi(l.path,ew(t[0]))),r++;continue}let a=bs(o)?o.outlets[J]:`${o}`,s=r<t.length-1?t[r+1]:null;a&&s&&gd(s)?(i.push(new Bi(a,ew(s))),r+=2):(i.push(new Bi(a,{})),r++)}return new De(i,{})}function Gk(e){let n={};return Object.entries(e).forEach(([t,i])=>{typeof i=="string"&&(i=[i]),i!==null&&(n[t]=Th(new De([],{}),0,i))}),n}function ew(e){let n={};return Object.entries(e).forEach(([t,i])=>n[t]=`${i}`),n}function tw(e,n,t){return e==t.path&&Bn(n,t.parameters)}var ww=new _(""),vd=class{rootInjector;outlet=null;route=null;children;attachRef=null;get injector(){return this.route?.snapshot._environmentInjector??this.rootInjector}constructor(n){this.rootInjector=n,this.children=new kr(this.rootInjector)}resetChildren(){this.children=new kr(this.rootInjector)}},kr=(()=>{class e{rootInjector;contexts=new Map;constructor(t){this.rootInjector=t}onChildOutletCreated(t,i){let r=this.getOrCreateContext(t);r.outlet=i,this.contexts.set(t,r)}onChildOutletDestroyed(t){let i=this.getContext(t);i&&(i.outlet=null,i.attachRef=null)}onOutletDeactivated(){let t=this.contexts;return this.contexts=new Map,t}onOutletReAttached(t){this.contexts=t}getOrCreateContext(t){let i=this.getContext(t);return i||(i=new vd(this.rootInjector),this.contexts.set(t,i)),i}getContext(t){return this.contexts.get(t)||null}static \u0275fac=function(i){return new(i||e)(F(Ge))};static \u0275prov=oe({token:e,factory:e.\u0275fac,providedIn:"root"})}return e})(),yd=class{_root;constructor(n){this._root=n}get root(){return this._root.value}parent(n){let t=this.pathFromRoot(n);return t.length>1?t[t.length-2]:null}children(n){let t=kh(n,this._root);return t?t.children.map(i=>i.value):[]}firstChild(n){let t=kh(n,this._root);return t&&t.children.length>0?t.children[0].value:null}siblings(n){let t=Ah(n,this._root);return t.length<2?[]:t[t.length-2].children.map(r=>r.value).filter(r=>r!==n)}pathFromRoot(n){return Ah(n,this._root).map(t=>t.value)}};function kh(e,n){if(e===n.value)return n;for(let t of n.children){let i=kh(e,t);if(i)return i}return null}function Ah(e,n){if(e===n.value)return[n];for(let t of n.children){let i=Ah(e,t);if(i.length)return i.unshift(n),i}return[]}var Mt=class{value;children;constructor(n,t){this.value=n,this.children=t}toString(){return`TreeNode(${this.value})`}};function To(e){let n={};return e&&e.children.forEach(t=>n[t.value.outlet]=t),n}var vs=class extends yd{snapshot;constructor(n,t){super(n),this.snapshot=t}toString(){return this.snapshot.toString()}};function Sw(e,n){let t=qk(e,n),i=new nt([new Bi("",{})]),r=new nt({}),o=new nt({}),a=new nt({}),s=new nt(""),l=new Sn(i,r,a,s,o,J,e,t.root);l.snapshot=t.root;let c=new Mt(l,[]),d=new vs(c,t);return Ad(d,c),d}function qk(e,n){let t={},i={},r={},a=new Ro([],t,r,"",i,J,e,null,{},n);return new ys("",new Mt(a,[]))}var Sn=class{urlSubject;paramsSubject;queryParamsSubject;fragmentSubject;dataSubject;outlet;component;snapshot;_futureSnapshot;_routerState;_paramMap;_queryParamMap;title;url;params;queryParams;fragment;data;_ownResources;_ownRawResourcesSignal;_resourceContextSignal;resources;_localInjector;pending;paramsSignal;queryParamsSignal;paramMapSignal;queryParamMapSignal;fragmentSignal;dataSignal;constructor(n,t,i,r,o,a,s,l){this.urlSubject=n,this.paramsSubject=t,this.queryParamsSubject=i,this.fragmentSubject=r,this.dataSubject=o,this.outlet=a,this.component=s,this._futureSnapshot=l,this.title=this.dataSubject?.pipe(z(c=>c[Cs]))??H(void 0),this.url=n,this.params=t,this.queryParams=i,this.fragment=r,this.data=o}get routeConfig(){return this._futureSnapshot.routeConfig}get root(){return this._routerState.root}get parent(){return this._routerState.parent(this)}get firstChild(){return this._routerState.firstChild(this)}get children(){return this._routerState.children(this)}get pathFromRoot(){return this._routerState.pathFromRoot(this)}get paramMap(){return this._paramMap??=this.params.pipe(z(n=>Tr(n))),this._paramMap}get queryParamMap(){return this._queryParamMap??=this.queryParams.pipe(z(n=>Tr(n))),this._queryParamMap}toString(){return this.snapshot?this.snapshot.toString():`Future(${this._futureSnapshot})`}_setPending(n){this._futureSnapshot=n,this.pending?.set(!0)}},Wk="always";function Bh(e,n,t){let i,{routeConfig:r}=e;return n!==null&&(t==="always"||r?.path===""||!n.component&&!n.routeConfig?.loadComponent)?i={params:Object.keys(e.params).length===0?n.params:Object.freeze(v(v({},n.params),e.params)),data:Object.freeze(v(v({},n.data),e.data)),resolve:v(v(v(v({},e.data),n.data),r?.data),e._resolvedData)}:i={params:Object.freeze(v({},e.params)),data:Object.freeze(v({},e.data)),resolve:v(v({},e.data),e._resolvedData??{})},r&&Ew(r)&&(i.resolve[Cs]=r.title),i}var Ro=class{url;params;queryParams;fragment;data;outlet;component;routeConfig;_resolve;_resolvedData;_routerState;_paramMap;_queryParamMap;_environmentInjector;resources;get title(){return this.data?.[Cs]}constructor(n,t,i,r,o,a,s,l,c,d){this.url=n,this.params=t,this.queryParams=i,this.fragment=r,this.data=o,this.outlet=a,this.component=s,this.routeConfig=l,this._resolve=c,this._environmentInjector=d}get root(){return this._routerState.root}get parent(){return this._routerState.parent(this)}get firstChild(){return this._routerState.firstChild(this)}get children(){return this._routerState.children(this)}get pathFromRoot(){return this._routerState.pathFromRoot(this)}get paramMap(){return this._paramMap??=Tr(this.params),this._paramMap}get queryParamMap(){return this._queryParamMap??=Tr(this.queryParams),this._queryParamMap}toString(){let n=this.url.map(i=>i.toString()).join("/"),t=this.routeConfig?this.routeConfig.path:"";return`Route(url:'${n}', path:'${t}')`}},ys=class extends yd{url;constructor(n,t){super(t),this.url=n,Ad(this,t)}toString(){return Cw(this._root)}};function Ad(e,n){n.value._routerState=e,n.children.forEach(t=>Ad(e,t))}function Cw(e){let n=e.children.length>0?` { ${e.children.map(Cw).join(", ")} } `:"";return`${e.value}${n}`}function Ch(e){if(e.snapshot){let n=e.snapshot,t=e._futureSnapshot;e.snapshot=t,Bn(n.queryParams,t.queryParams)||e.queryParamsSubject.next(t.queryParams),n.fragment!==t.fragment&&e.fragmentSubject.next(t.fragment),Bn(n.params,t.params)||e.paramsSubject.next(t.params),_k(n.url,t.url)||e.urlSubject.next(t.url),Bn(n.data,t.data)||e.dataSubject.next(t.data)}else e.snapshot=e._futureSnapshot,e.dataSubject.next(e._futureSnapshot.data)}function Rh(e,n){let t=Bn(e.params,n.params)&&Ek(e.url,n.url),i=!e.parent!=!n.parent;return t&&!i&&(!e.parent||Rh(e.parent,n.parent))}function Ew(e){return typeof e.title=="string"||e.title===null}var Dw=new _(""),Ds=(()=>{class e{activated=null;get activatedComponentRef(){return this.activated}_activatedRoute=null;isErrorComponentActive=!1;name=J;activateEvents=new te;deactivateEvents=new te;attachEvents=new te;detachEvents=new te;routerOutletData=Kt();parentContexts=u(kr);location=u(Ft);changeDetector=u($e);inputBinder=u(Rd,{optional:!0});errorBoundaryHandler=u(ww,{optional:!0});supportsBindingToComponentInputs=!0;ngOnChanges(t){if(t.name){let{firstChange:i,previousValue:r}=t.name;if(i)return;this.isTrackedInParentContexts(r)&&(this.deactivate(),this.parentContexts.onChildOutletDestroyed(r)),this.initializeOutletWithName()}}ngOnDestroy(){this.isTrackedInParentContexts(this.name)&&this.parentContexts.onChildOutletDestroyed(this.name),this.inputBinder?.unsubscribeFromRouteData(this)}isTrackedInParentContexts(t){return this.parentContexts.getContext(t)?.outlet===this}ngOnInit(){this.initializeOutletWithName()}initializeOutletWithName(){if(this.parentContexts.onChildOutletCreated(this.name,this),this.activated)return;let t=this.parentContexts.getContext(this.name);t?.route&&(t.attachRef?this.attach(t.attachRef,t.route):this.activateWith(t.route,t.injector))}get isActivated(){return!!this.activated}get component(){if(!this.activated)throw new E(4012,!1);return this.activated.instance}get activatedRoute(){if(!this.activated)throw new E(4012,!1);return this._activatedRoute}get activatedRouteData(){return this._activatedRoute?this._activatedRoute.snapshot.data:{}}detach(){if(!this.activated)throw new E(4012,!1);this.isErrorComponentActive=!1,this.location.detach();let t=this.activated;return this.activated=null,this._activatedRoute=null,this.detachEvents.emit(t.instance),t}attach(t,i){this.activated=t,this._activatedRoute=i,this.isErrorComponentActive=!1,this.location.insert(t.hostView),this.inputBinder?.bindActivatedRouteToOutletComponent(this,this.location.injector),this.attachEvents.emit(t.instance)}deactivate(){this._activatedRoute=null,this.destroyActivatedComponent()}activateWith(t,i){if(this.isActivated)throw new E(4013,!1);this._activatedRoute=t,this.isErrorComponentActive=!1;let o=t.snapshot.component,a=this.parentContexts.getOrCreateContext(this.name).children,s=this.errorBoundaryHandler,l=s?(d,m)=>{s.handleError(d,m,this,t,i,a)}:void 0,c;try{c=this.activateComponent(o,t,i,a,l)}catch(d){if(l){l(d);return}throw d}this.changeDetector.markForCheck(),this.activateEvents.emit(c.instance)}destroyActivatedComponent(){if(!this.activated)return;let t=this.component,i=this.isErrorComponentActive;this.inputBinder?.unsubscribeFromRouteData(this),this.activated.destroy(),this.activated=null,this.isErrorComponentActive=!1,i||this.deactivateEvents.emit(t)}activateComponent(t,i,r,o,a){let s=this.location.createComponent(t,{index:this.location.length,injector:new Oh(i,o,this.location.injector,this.routerOutletData),environmentInjector:r,onError:a});return this.activated=s,this.inputBinder?.bindActivatedRouteToOutletComponent(this,this.location.injector),s}static \u0275fac=function(i){return new(i||e)};static \u0275dir=M({type:e,selectors:[["router-outlet"]],inputs:{name:"name",routerOutletData:[1,"routerOutletData"]},outputs:{activateEvents:"activate",deactivateEvents:"deactivate",attachEvents:"attach",detachEvents:"detach"},exportAs:["outlet"],features:[Je]})}return e})(),Oh=class{route;childContexts;parent;outletData;constructor(n,t,i,r){this.route=n,this.childContexts=t,this.parent=i,this.outletData=r}get(n,t){return n===Sn?this.route:n===kr?this.childContexts:n===Dw?this.outletData:this.parent.get(n,t)}},Rd=new _("");var zh=(()=>{class e{static \u0275fac=function(i){return new(i||e)};static \u0275cmp=j({type:e,selectors:[["ng-component"]],exportAs:["emptyRouterOutlet"],decls:1,vars:0,template:function(i,r){i&1&&He(0,"router-outlet")},dependencies:[Ds],encapsulation:2,changeDetection:1})}return e})();function Uh(e){let n=e.children&&e.children.map(Uh),t=n?$(v({},e),{children:n}):v({},e);return!t.component&&!t.loadComponent&&(n||t.loadChildren)&&t.outlet&&t.outlet!==J&&(t.component=zh),t}var ps="imperative",lt=(function(e){return e[e.NavigationStart=0]="NavigationStart",e[e.NavigationEnd=1]="NavigationEnd",e[e.NavigationCancel=2]="NavigationCancel",e[e.NavigationError=3]="NavigationError",e[e.RoutesRecognized=4]="RoutesRecognized",e[e.ResolveStart=5]="ResolveStart",e[e.ResolveEnd=6]="ResolveEnd",e[e.GuardsCheckStart=7]="GuardsCheckStart",e[e.GuardsCheckEnd=8]="GuardsCheckEnd",e[e.RouteConfigLoadStart=9]="RouteConfigLoadStart",e[e.RouteConfigLoadEnd=10]="RouteConfigLoadEnd",e[e.ChildActivationStart=11]="ChildActivationStart",e[e.ChildActivationEnd=12]="ChildActivationEnd",e[e.ActivationStart=13]="ActivationStart",e[e.ActivationEnd=14]="ActivationEnd",e[e.Scroll=15]="Scroll",e[e.NavigationSkipped=16]="NavigationSkipped",e})(lt||{}),Zt=class{id;url;constructor(n,t){this.id=n,this.url=t}},Ar=class extends Zt{type=lt.NavigationStart;navigationTrigger;restoredState;constructor(n,t,i="imperative",r=null){super(n,t),this.navigationTrigger=i,this.restoredState=r}toString(){return`NavigationStart(id: ${this.id}, url: '${this.url}')`}},Un=class extends Zt{urlAfterRedirects;type=lt.NavigationEnd;constructor(n,t,i){super(n,t),this.urlAfterRedirects=i}toString(){return`NavigationEnd(id: ${this.id}, url: '${this.url}', urlAfterRedirects: '${this.urlAfterRedirects}')`}},ht=(function(e){return e[e.Redirect=0]="Redirect",e[e.SupersededByNewNavigation=1]="SupersededByNewNavigation",e[e.NoDataFromResolver=2]="NoDataFromResolver",e[e.GuardRejected=3]="GuardRejected",e[e.Aborted=4]="Aborted",e})(ht||{}),_s=(function(e){return e[e.IgnoredSameUrlNavigation=0]="IgnoredSameUrlNavigation",e[e.IgnoredByUrlHandlingStrategy=1]="IgnoredByUrlHandlingStrategy",e})(_s||{}),un=class extends Zt{reason;code;type=lt.NavigationCancel;constructor(n,t,i,r){super(n,t),this.reason=i,this.code=r}toString(){return`NavigationCancel(id: ${this.id}, url: '${this.url}')`}};function Iw(e){return e instanceof un&&(e.code===ht.Redirect||e.code===ht.SupersededByNewNavigation)}var di=class extends Zt{reason;code;type=lt.NavigationSkipped;constructor(n,t,i,r){super(n,t),this.reason=i,this.code=r}},Rr=class extends Zt{error;target;type=lt.NavigationError;constructor(n,t,i,r){super(n,t),this.error=i,this.target=r}toString(){return`NavigationError(id: ${this.id}, url: '${this.url}', error: ${this.error})`}},xs=class extends Zt{urlAfterRedirects;state;type=lt.RoutesRecognized;constructor(n,t,i,r){super(n,t),this.urlAfterRedirects=i,this.state=r}toString(){return`RoutesRecognized(id: ${this.id}, url: '${this.url}', urlAfterRedirects: '${this.urlAfterRedirects}', state: ${this.state})`}},_d=class extends Zt{urlAfterRedirects;state;type=lt.GuardsCheckStart;constructor(n,t,i,r){super(n,t),this.urlAfterRedirects=i,this.state=r}toString(){return`GuardsCheckStart(id: ${this.id}, url: '${this.url}', urlAfterRedirects: '${this.urlAfterRedirects}', state: ${this.state})`}},xd=class extends Zt{urlAfterRedirects;state;shouldActivate;type=lt.GuardsCheckEnd;constructor(n,t,i,r,o){super(n,t),this.urlAfterRedirects=i,this.state=r,this.shouldActivate=o}toString(){return`GuardsCheckEnd(id: ${this.id}, url: '${this.url}', urlAfterRedirects: '${this.urlAfterRedirects}', state: ${this.state}, shouldActivate: ${this.shouldActivate})`}},wd=class extends Zt{urlAfterRedirects;state;type=lt.ResolveStart;constructor(n,t,i,r){super(n,t),this.urlAfterRedirects=i,this.state=r}toString(){return`ResolveStart(id: ${this.id}, url: '${this.url}', urlAfterRedirects: '${this.urlAfterRedirects}', state: ${this.state})`}},Sd=class extends Zt{urlAfterRedirects;state;type=lt.ResolveEnd;constructor(n,t,i,r){super(n,t),this.urlAfterRedirects=i,this.state=r}toString(){return`ResolveEnd(id: ${this.id}, url: '${this.url}', urlAfterRedirects: '${this.urlAfterRedirects}', state: ${this.state})`}},Cd=class{route;type=lt.RouteConfigLoadStart;constructor(n){this.route=n}toString(){return`RouteConfigLoadStart(path: ${this.route.path})`}},Ed=class{route;type=lt.RouteConfigLoadEnd;constructor(n){this.route=n}toString(){return`RouteConfigLoadEnd(path: ${this.route.path})`}},Dd=class{snapshot;type=lt.ChildActivationStart;constructor(n){this.snapshot=n}toString(){return`ChildActivationStart(path: '${this.snapshot.routeConfig&&this.snapshot.routeConfig.path||""}')`}},Id=class{snapshot;type=lt.ChildActivationEnd;constructor(n){this.snapshot=n}toString(){return`ChildActivationEnd(path: '${this.snapshot.routeConfig&&this.snapshot.routeConfig.path||""}')`}},Md=class{snapshot;type=lt.ActivationStart;constructor(n){this.snapshot=n}toString(){return`ActivationStart(path: '${this.snapshot.routeConfig&&this.snapshot.routeConfig.path||""}')`}},Nd=class{snapshot;type=lt.ActivationEnd;constructor(n){this.snapshot=n}toString(){return`ActivationEnd(path: '${this.snapshot.routeConfig&&this.snapshot.routeConfig.path||""}')`}};var Oo=class{},ws=class{},Fo=class{url;navigationBehaviorOptions;constructor(n,t){this.url=n,this.navigationBehaviorOptions=t}};function Kk(e){return!(e instanceof Oo)&&!(e instanceof Fo)&&!(e instanceof ws)}function Yk(e,n,t){let i=new Set,r=Ss(e,n._root,t?t._root:void 0,i);return{newlyCreatedRoutes:i,state:new vs(r,n)}}function Ss(e,n,t,i){if(t&&e.shouldReuseRoute(n.value,t.value.snapshot)){let r=t.value;r._setPending(n.value);let o=Zk(e,n,t,i);return new Mt(r,o)}else{if(e.shouldAttach(n.value)){let a=e.retrieve(n.value);if(a!==null){let s=a.route;return s.value._setPending(n.value),s.children=n.children.map(l=>Ss(e,l,void 0,i)),s}}let r=Qk(n.value);r._setPending(n.value),i.add(r);let o=n.children.map(a=>Ss(e,a,void 0,i));return new Mt(r,o)}}function Zk(e,n,t,i){return n.children.map(r=>{for(let o of t.children)if(e.shouldReuseRoute(r.value,o.value.snapshot))return Ss(e,r,o,i);return Ss(e,r,void 0,i)})}function Qk(e){return new Sn(new nt(e.url),new nt(e.params),new nt(e.queryParams),new nt(e.fragment),new nt(e.data),e.outlet,e.component,e)}var ui=class e extends Error{redirectTo;navigationBehaviorOptions;constructor(n,t){super(),this.redirectTo=n,this.navigationBehaviorOptions=t,Object.setPrototypeOf(this,e.prototype)}},Mw="ngNavigationCancelingError";function hs(e,n){let{redirectTo:t,navigationBehaviorOptions:i}=Ui(n)?{redirectTo:n,navigationBehaviorOptions:void 0}:n,r=Nw(!1,ht.Redirect);return r.url=t,r.navigationBehaviorOptions=i,r}function Nw(e,n){let t=new Error(`NavigationCancelingError: ${e||""}`);return t[Mw]=!0,t.cancellationCode=n,t}function Xk(e){return Tw(e)&&Ui(e.url)}function Tw(e){return!!e&&e[Mw]}var Fh=class{routeReuseStrategy;futureState;currState;forwardEvent;inputBindingEnabled;constructor(n,t,i,r,o){this.routeReuseStrategy=n,this.futureState=t,this.currState=i,this.forwardEvent=r,this.inputBindingEnabled=o}activate(n){Ad(this.futureState,this.futureState._root);let t=this.futureState._root,i=this.currState?this.currState._root:null;this.deactivateChildRoutes(t,i,n),Ch(this.futureState.root),this.activateChildRoutes(t,i,n)}deactivateChildRoutes(n,t,i){let r=To(t);n.children.forEach(o=>{let a=o.value.outlet;this.deactivateRoutes(o,r[a],i),delete r[a]}),Object.values(r).forEach(o=>{this.deactivateRouteAndItsChildren(o,i)})}deactivateRoutes(n,t,i){let r=n.value,o=t?t.value:null;if(r===o)if(r.component){let a=i.getContext(r.outlet);a&&this.deactivateChildRoutes(n,t,a.children)}else this.deactivateChildRoutes(n,t,i);else o&&this.deactivateRouteAndItsChildren(t,i)}deactivateRouteAndItsChildren(n,t){!t.getContext(n.value.outlet)?.outlet?.isErrorComponentActive&&n.value.component&&this.routeReuseStrategy.shouldDetach(n.value.snapshot)?this.detachAndStoreRouteSubtree(n,t):this.deactivateRouteAndOutlet(n,t)}detachAndStoreRouteSubtree(n,t){let i=t.getContext(n.value.outlet),r=i&&n.value.component?i.children:t,o=To(n);for(let a of Object.values(o))this.deactivateRouteAndItsChildren(a,r);if(i&&i.outlet){let a=i.outlet.detach(),s=i.children.contexts;i.resetChildren(),this.routeReuseStrategy.store(n.value.snapshot,{componentRef:a,route:n,contexts:s})}}deactivateRouteAndOutlet(n,t){let i=t.getContext(n.value.outlet),r=i&&n.value.component?i.children:t,o=To(n);for(let a of Object.values(o))this.deactivateRouteAndItsChildren(a,r);i&&(i.outlet&&(i.outlet.deactivate(),i.children.onOutletDeactivated()),i.attachRef=null,i.route=null),n.value._localInjector?.destroy()}activateChildRoutes(n,t,i){let r=To(t);n.children.forEach(o=>{this.activateRoutes(o,r[o.value.outlet],i),this.forwardEvent(new Nd(o.value.snapshot))}),n.children.length&&this.forwardEvent(new Id(n.value.snapshot))}activateRoutes(n,t,i){let r=n.value,o=t?t.value:null;if(Ch(r),r===o)if(r.component){let a=i.getOrCreateContext(r.outlet);a.outlet?.isErrorComponentActive&&(a.outlet.deactivate(),a.outlet.activateWith(r,a.injector)),this.activateChildRoutes(n,t,a.children)}else this.activateChildRoutes(n,t,i);else if(r.component){let a=i.getOrCreateContext(r.outlet);if(this.routeReuseStrategy.shouldAttach(r.snapshot)){let s=this.routeReuseStrategy.retrieve(r.snapshot);this.routeReuseStrategy.store(r.snapshot,null),a.children.onOutletReAttached(s.contexts),a.attachRef=s.componentRef,a.route=s.route.value,a.outlet&&a.outlet.attach(s.componentRef,s.route.value),Ch(s.route.value),this.activateChildRoutes(n,null,a.children)}else a.attachRef=null,a.route=r,a.outlet&&a.outlet.activateWith(r,a.injector),this.activateChildRoutes(n,null,a.children)}else this.activateChildRoutes(n,null,i)}},Td=class{path;route;constructor(n){this.path=n,this.route=this.path[this.path.length-1]}},Ao=class{component;route;constructor(n,t){this.component=n,this.route=t}};function Jk(e,n,t){let i=e._root,r=n?n._root:null;return ms(i,r,t,[i.value])}function eA(e){let n=e.routeConfig?e.routeConfig.canActivateChild:null;return!n||n.length===0?null:{node:e,guards:n}}function jo(e,n){let t=Symbol(),i=n.get(e,t);return i===t?typeof e=="function"&&!ym(e)?e:n.get(e):i}function ms(e,n,t,i,r={canDeactivateChecks:[],canActivateChecks:[]}){let o=To(n);return e.children.forEach(a=>{tA(a,o[a.value.outlet],t,i.concat([a.value]),r),delete o[a.value.outlet]}),Object.entries(o).forEach(([a,s])=>gs(s,t.getContext(a),t,r)),r}function tA(e,n,t,i,r={canDeactivateChecks:[],canActivateChecks:[]}){let o=e.value,a=n?n.value:null,s=t?t.getContext(e.value.outlet):null;if(a&&o.routeConfig===a.routeConfig){let l=nA(a,o,o.routeConfig.runGuardsAndResolvers);l?r.canActivateChecks.push(new Td(i)):(o.data=a.data,o._resolvedData=a._resolvedData),o.component?ms(e,n,s?s.children:null,i,r):ms(e,n,t,i,r),l&&s&&s.outlet&&s.outlet.isActivated&&r.canDeactivateChecks.push(new Ao(s.outlet.component,a))}else a&&gs(n,s,t,r),r.canActivateChecks.push(new Td(i)),o.component?ms(e,null,s?s.children:null,i,r):ms(e,null,t,i,r);return r}function nA(e,n,t){if(typeof t=="function")return it(n._environmentInjector,()=>t(e,n));switch(t){case"pathParamsChange":return!Nr(e.url,n.url);case"pathParamsOrQueryParamsChange":return!Nr(e.url,n.url)||!Bn(e.queryParams,n.queryParams);case"always":return!0;case"paramsOrQueryParamsChange":return!Rh(e,n)||!Bn(e.queryParams,n.queryParams);default:return!Rh(e,n)}}function gs(e,n,t,i){let r=To(e),o=e.value;Object.entries(r).forEach(([a,s])=>{o.component?n?gs(s,n.children.getContext(a),n.children,i):gs(s,null,null,i):gs(s,t?t.getContext(a):null,t,i)}),o.component?n&&n.outlet&&n.outlet.isActivated?i.canDeactivateChecks.push(new Ao(n.outlet.component,o)):i.canDeactivateChecks.push(new Ao(null,o)):i.canDeactivateChecks.push(new Ao(null,o))}function Is(e){return typeof e=="function"}function iA(e){return typeof e=="boolean"}function rA(e){return e&&Is(e.canLoad)}function oA(e){return e&&Is(e.canActivate)}function aA(e){return e&&Is(e.canActivateChild)}function sA(e){return e&&Is(e.canDeactivate)}function lA(e){return e&&Is(e.canMatch)}function kw(e){return e instanceof nr||e?.name==="EmptyError"}var cd=Symbol("INITIAL_VALUE");function Po(){return ut(e=>Qr(e.map(n=>n.pipe(At(1),yi(t=>{if(t instanceof ui)return H(t);throw t}),dt(cd)))).pipe(z(n=>{for(let t of n)if(t!==!0){if(t===cd)return cd;if(t===!1||cA(t))return t}return!0}),Ae(n=>n!==cd),At(1)))}function cA(e){return Ui(e)||e instanceof ui}function Aw(e){return new Y(n=>{if(e.aborted){n.next(),n.complete();return}let t=()=>{n.next(),n.complete()};return e.addEventListener("abort",t),()=>e.removeEventListener("abort",t)})}function Rw(e){return Qe(Aw(e))}function dA(e){return xt(n=>{let{targetSnapshot:t,currentSnapshot:i,guards:{canActivateChecks:r,canDeactivateChecks:o}}=n;return o.length===0&&r.length===0?H($(v({},n),{guardsResult:!0})):uA(o,t,i).pipe(xt(a=>a&&iA(a)?mA(t,r,e):H(a)),z(a=>$(v({},n),{guardsResult:a})))})}function uA(e,n,t){return Ve(e).pipe(xt(i=>bA(i.component,i.route,t,n)),Kn(i=>i!==!0,!0))}function mA(e,n,t){return Ve(n).pipe(Xr(i=>vi(pA(i.route.parent,t),fA(i.route,t),gA(e,i.path),hA(e,i.route))),Kn(i=>i!==!0,!0))}function fA(e,n){return e!==null&&n&&n(new Md(e)),H(!0)}function pA(e,n){return e!==null&&n&&n(new Dd(e)),H(!0)}function hA(e,n){let t=n.routeConfig?n.routeConfig.canActivate:null;if(!t||t.length===0)return H(!0);let i=t.map(r=>da(()=>{let o=n._environmentInjector,a=jo(r,o),s=oA(a)?a.canActivate(n,e):it(o,()=>a(n,e));return Es(s).pipe(Kn())}));return H(i).pipe(Po())}function gA(e,n){let t=n[n.length-1],r=n.slice(0,n.length-1).reverse().map(o=>eA(o)).filter(o=>o!==null).map(o=>da(()=>{let a=o.guards.map(s=>{let l=o.node._environmentInjector,c=jo(s,l),d=aA(c)?c.canActivateChild(t,e):it(l,()=>c(t,e));return Es(d).pipe(Kn())});return H(a).pipe(Po())}));return H(r).pipe(Po())}function bA(e,n,t,i){let r=n&&n.routeConfig?n.routeConfig.canDeactivate:null;if(!r||r.length===0)return H(!0);let o=r.map(a=>{let s=n._environmentInjector,l=jo(a,s);return Hh(()=>sA(l)?l.canDeactivate(e,n,t,i):it(s,()=>l(e,n,t,i))).pipe(Kn())});return H(o).pipe(Po())}function vA(e,n,t,i,r){let o=n.canLoad;if(o===void 0||o.length===0)return H(!0);let a=o.map(s=>{let l=jo(s,e),c=Hh(()=>rA(l)?l.canLoad(n,t):it(e,()=>l(n,t)));return r?c.pipe(Rw(r)):c});return H(a).pipe(Po(),Ow(i))}function Hh(e){try{return Es(e())}catch(n){return new Y(t=>t.error(n))}}function Ow(e){return ol(ot(n=>{if(typeof n!="boolean")throw hs(e,n)}),z(n=>n===!0))}function yA(e,n,t,i,r,o){let a=n.canMatch;if(!a||a.length===0)return H(!0);let s=a.map(l=>{let c=jo(l,e);return Hh(()=>lA(c)?c.canMatch(n,t,r):it(e,()=>c(n,t,r))).pipe(Rw(o))});return H(s).pipe(Po(),Ow(i))}function _A(e){return ut(n=>{let t=Fw(n.targetRouterState._root,e);return t.length===0?H(n):Ve(Promise.all(t).then(()=>n))})}function Fw(e,n){let t=[],i=e.value,r=i._futureSnapshot;if(r.routeConfig?._loadedComponent)r.component=r.routeConfig._loadedComponent,i.component=r.routeConfig._loadedComponent;else if(r.routeConfig?.loadComponent){let o=r._environmentInjector;t.push(n.loadComponent(o,r.routeConfig).then(a=>{r.component=a,i.component=a}))}for(let o of e.children)t.push(...Fw(o,n));return t}var Vn=class{urlTree;constructor(n){this.urlTree=n}};function xA(e){throw new E(4e3,!1)}function wA(e){throw Nw(!1,ht.GuardRejected)}var Ph=class{urlSerializer;urlTree;constructor(n,t){this.urlSerializer=n,this.urlTree=t}lineralizeSegments(n,t){return ve(this,null,function*(){let i=[],r=t.root;for(;;){if(i=i.concat(r.segments),r.numberOfChildren===0)return i;if(r.numberOfChildren>1||!r.children[J])throw xA(`${n.redirectTo}`);r=r.children[J]}})}applyRedirectCommands(n,t,i,r,o){return ve(this,null,function*(){let a=yield SA(t,r,o);if(a instanceof Yt)return new Vn(a);let s=this.applyRedirectCreateUrlTree(a,this.urlSerializer.parse(a),n,i);return a[0]==="/"?new Vn(s):s})}applyRedirectCreateUrlTree(n,t,i,r){let o=this.createSegmentGroup(n,t.root,i,r);return new Yt(o,this.createQueryParams(t.queryParams,this.urlTree.queryParams),t.fragment)}createQueryParams(n,t){let i={};return Object.entries(n).forEach(([r,o])=>{if(typeof o=="string"&&o[0]===":"){let s=o.substring(1);i[r]=t[s]}else i[r]=o}),i}createSegmentGroup(n,t,i,r){let o=this.createSegments(n,t.segments,i,r),a=Object.create(null);return Object.entries(t.children).forEach(([s,l])=>{a[s]=this.createSegmentGroup(n,l,i,r)}),new De(o,a)}createSegments(n,t,i,r){return t.map(o=>o.path[0]===":"?this.findPosParam(n,o,r):this.findOrReturn(o,i))}findPosParam(n,t,i){let r=i[t.path.substring(1)];if(!r)throw new E(4001,!1);return r}findOrReturn(n,t){let i=0;for(let r of t){if(r.path===n.path)return t.splice(i),r;i++}return n}};function SA(e,n,t){if(typeof e=="string")return Promise.resolve(e);let i=e;return fd(Es(it(t,()=>i(n))))}function Pw(e,n){return e.providers&&!e._injector&&(e._injector=Qa(e.providers,n,`Route: ${e.path}`)),e._injector??n}function zn(e){return e.outlet||J}function CA(e,n){let t=e.filter(i=>zn(i)===n);return t.push(...e.filter(i=>zn(i)!==n)),t}var Lh={matched:!1,consumedSegments:[],remainingSegments:[],parameters:{},positionalParamSegments:{}};function Lw(e){return{routeConfig:e.routeConfig,url:e.url,params:e.params,queryParams:e.queryParams,fragment:e.fragment,data:e.data,outlet:e.outlet,title:e.title,paramMap:e.paramMap,queryParamMap:e.queryParamMap}}function EA(e,n,t,i,r,o,a){let s=jw(e,n,t);if(!s.matched)return H(s);let l=Lw(o(s));return i=Pw(n,i),yA(i,n,t,r,l,a).pipe(z(c=>c===!0?s:v({},Lh)))}function jw(e,n,t){if(n.path==="")return n.pathMatch==="full"&&(e.hasChildren()||t.length>0)?v({},Lh):{matched:!0,consumedSegments:[],remainingSegments:t,parameters:{},positionalParamSegments:{}};let r=(n.matcher||rw)(t,e,n);if(!r)return v({},Lh);let o={};Object.entries(r.posParams??{}).forEach(([s,l])=>{o[s]=l.path});let a=r.consumed.length>0?v(v({},o),r.consumed[r.consumed.length-1].parameters):o;return{matched:!0,consumedSegments:r.consumed,remainingSegments:t.slice(r.consumed.length),parameters:a,positionalParamSegments:r.posParams??{}}}function nw(e,n,t,i){return t.length>0&&MA(e,t,i)?{segmentGroup:new De(n,IA(i,new De(t,e.children))),slicedSegments:[]}:t.length===0&&NA(e,t,i)?{segmentGroup:new De(e.segments,DA(e,t,i,e.children)),slicedSegments:t}:{segmentGroup:new De(e.segments,e.children),slicedSegments:t}}function DA(e,n,t,i){let r={};for(let o of t)if(Od(e,n,o)&&!i[zn(o)]){let a=new De([],{});r[zn(o)]=a}return v(v({},i),r)}function IA(e,n){let t={};t[J]=n;for(let i of e)if(i.path===""&&zn(i)!==J){let r=new De([],{});t[zn(i)]=r}return t}function MA(e,n,t){return t.some(i=>Od(e,n,i)&&zn(i)!==J)}function NA(e,n,t){return t.some(i=>Od(e,n,i))}function Od(e,n,t){return(e.hasChildren()||n.length>0)&&t.pathMatch==="full"?!1:t.path===""}function TA(e,n,t){return n.length===0&&!e.hasChildren()}var jh=class{},Pt=class{segmentGroup;constructor(n=null){this.segmentGroup=n}};function kA(e,n,t,i,r,o,a,s){return ve(this,null,function*(){return new Vh(e,n,t,i,r,a,o,s).recognize()})}var AA=31,Vh=class{injector;configLoader;rootComponentType;config;urlTree;paramsInheritanceStrategy;urlSerializer;abortSignal;applyRedirects;absoluteRedirectCount=0;allowRedirects=!0;queryParams;constructor(n,t,i,r,o,a,s,l){this.injector=n,this.configLoader=t,this.rootComponentType=i,this.config=r,this.urlTree=o,this.paramsInheritanceStrategy=a,this.urlSerializer=s,this.abortSignal=l,this.applyRedirects=new Ph(this.urlSerializer,this.urlTree),this.queryParams=Object.freeze(v({},this.urlTree.queryParams))}noMatchError(n){return new E(4002,`'${n.segmentGroup}'`)}recognize(){return ve(this,null,function*(){let n=nw(this.urlTree.root,[],[],this.config).segmentGroup,{children:t,rootSnapshot:i}=yield this.match(n),r=new Mt(i,t),o=new ys("",r),a=bw(i,[],this.urlTree.queryParams,this.urlTree.fragment);return a.queryParams=this.urlTree.queryParams,o.url=this.urlSerializer.serialize(a),{state:o,tree:a}})}match(n){return ve(this,null,function*(){let t=new Ro([],Object.freeze({}),this.queryParams,this.urlTree.fragment,Object.freeze({}),J,this.rootComponentType,null,{},this.injector),i=yield this.processSegmentGroup(this.injector,this.config,n,J,t);if(i instanceof Vn)return this.absoluteRedirectCount++,this.absoluteRedirectCount>AA&&(this.allowRedirects=!1),this.urlTree=i.urlTree,this.queryParams=Object.freeze(v({},this.urlTree.queryParams)),this.match(i.urlTree.root);if(i instanceof Pt)throw this.noMatchError(i);return{children:i,rootSnapshot:t}})}processSegmentGroup(n,t,i,r,o){return ve(this,null,function*(){if(i.segments.length===0&&i.hasChildren())return this.processChildren(n,t,i,o);let a=yield this.processSegment(n,t,i,i.segments,r,!0,o);return a instanceof Pt||a instanceof Vn?a:a instanceof Mt?[a]:[]})}processChildren(n,t,i,r){return ve(this,null,function*(){let o=[];for(let l of Object.keys(i.children))l==="primary"?o.unshift(l):o.push(l);let a=[];for(let l of o){let c=i.children[l],d=CA(t,l),m=yield this.processSegment(n,d,c,c.segments,l,!0,r);if(m instanceof Pt||m instanceof Vn)return m;m instanceof Mt&&a.push(m)}let s=Vw(a);return RA(s),s})}processSegment(n,t,i,r,o,a,s){return ve(this,null,function*(){for(let l of t)try{let c=yield this.processSegmentAgainstRoute(l._injector??n,t,l,i,r,o,a,s);if(c instanceof Pt)continue;return c}catch(c){if(kw(c))continue;throw c}return TA(i,r)?new jh:new Pt(i)})}processSegmentAgainstRoute(n,t,i,r,o,a,s,l){return ve(this,null,function*(){return zn(i)!==a&&(a===J||!Od(r,o,i)||!i.children?.length&&!i.loadChildren||o.length===0&&!r.hasChildren())?new Pt:i.redirectTo===void 0?this.matchSegmentAgainstRoute(n,r,i,o,a,l):this.allowRedirects&&s?this.expandSegmentAgainstRouteUsingRedirect(n,r,t,i,o,a,l):new Pt})}expandSegmentAgainstRouteUsingRedirect(n,t,i,r,o,a,s){return ve(this,null,function*(){let{matched:l,parameters:c,consumedSegments:d,positionalParamSegments:m,remainingSegments:p}=jw(t,r,o);if(!l)return new Pt;let f=this.createSnapshot(n,r,o,c,s);if(this.abortSignal.aborted)throw new Error(this.abortSignal.reason);let h=yield this.applyRedirects.applyRedirectCommands(d,r.redirectTo,m,Lw(f),n);if(h instanceof Vn)return h;let g=yield this.applyRedirects.lineralizeSegments(r,h);return this.processSegment(n,i,t,g.concat(p),a,!1,s)})}createSnapshot(n,t,i,r,o){let a=new Ro(i,r,this.queryParams,this.urlTree.fragment,PA(t),zn(t),t.component??t._loadedComponent??null,t,LA(t),n),s=Bh(a,o,this.paramsInheritanceStrategy);return a.params=s.params,a.data=s.data,a}matchSegmentAgainstRoute(n,t,i,r,o,a){return ve(this,null,function*(){if(this.abortSignal.aborted)throw new Error(this.abortSignal.reason);let s=R=>this.createSnapshot(n,i,R.consumedSegments,R.parameters,a),l=yield fd(EA(t,i,r,n,this.urlSerializer,s,this.abortSignal));if(i.path==="**"&&(t.children={}),!l?.matched)return new Pt;n=Pw(i,n);let{routes:c}=yield this.getChildConfig(n,i,r),d=i._loadedInjector??n,{parameters:m,consumedSegments:p,remainingSegments:f}=l,h=this.createSnapshot(n,i,p,m,a),g=zn(i)===o,{segmentGroup:D,slicedSegments:P}=g?nw(t,p,f,c):{segmentGroup:t,slicedSegments:f};if(g&&P.length===0&&D.hasChildren()){let R=yield this.processChildren(d,c,D,h);return R instanceof Pt||R instanceof Vn?R:new Mt(h,R)}if(g&&c.length===0&&P.length===0)return new Mt(h,[]);let w=yield this.processSegment(d,c,D,P,g?J:o,!0,h);return w instanceof Pt||w instanceof Vn?w:!g&&!(w instanceof Mt)?new Pt:new Mt(h,w instanceof Mt?[w]:[])})}getChildConfig(n,t,i){return ve(this,null,function*(){if(t.children)return{routes:t.children,injector:n};if(t.loadChildren){if(t._loadedRoutes!==void 0){let o=t._loadedNgModuleFactory;return o&&!t._loadedInjector&&(t._loadedInjector=o.create(n).injector),{routes:t._loadedRoutes,injector:t._loadedInjector}}if(this.abortSignal.aborted)throw new Error(this.abortSignal.reason);if(yield fd(vA(n,t,i,this.urlSerializer,this.abortSignal))){let o=yield this.configLoader.loadChildren(n,t);return t._loadedRoutes=o.routes,t._loadedInjector=o.injector,t._loadedNgModuleFactory=o.factory,o}throw wA(t)}return{routes:[],injector:n}})}};function RA(e){e.sort((n,t)=>n.value.outlet===J?-1:t.value.outlet===J?1:n.value.outlet.localeCompare(t.value.outlet))}function OA(e){let n=e.value.routeConfig;return n&&n.path===""}function Vw(e){let n=[],t=new Set;for(let r of e){if(!OA(r)){n.push(r);continue}let o=n.find(a=>r.value.routeConfig===a.value.routeConfig);o!==void 0?(o.children.push(...r.children),t.add(o)):n.push(r)}for(let r of t){let o=Vw(r.children);n.push(new Mt(r.value,o))}let i=n.filter(r=>!t.has(r));return FA(i),i}function FA(e){let n=Object.create(null);e.forEach(t=>{let i=n[t.value.outlet];if(i){let r=i.url.map(a=>a.toString()).join("/"),o=t.value.url.map(a=>a.toString()).join("/");throw new E(4006,!1)}n[t.value.outlet]=t.value})}function PA(e){return e.data||{}}function LA(e){return e.resolve||{}}function jA(e,n,t,i,r,o,a){return xt(s=>ve(null,null,function*(){let{state:l,tree:c}=yield kA(e,n,t,i,s.extractedUrl,r,o,a);return $(v({},s),{targetSnapshot:l,urlAfterRedirects:c})}))}function VA(e){return xt(n=>{let{targetSnapshot:t,guards:{canActivateChecks:i}}=n;if(!i.length)return H(n);let r=new Set(i.map(s=>s.route)),o=new Set;for(let s of r)if(!o.has(s))for(let l of Bw(s))o.add(l);let a=0;return Ve(o).pipe(Xr(s=>r.has(s)?BA(s,t,e):(s.data=Bh(s,s.parent,e).resolve,H(void 0))),ot(()=>a++),Nl(1),xt(s=>a===o.size?H(n):ze))})}function Bw(e){let n=e.children.map(t=>Bw(t)).flat();return[e,...n]}function BA(e,n,t){let i=e.routeConfig,r=i?.title!==void 0&&!Ew(i)?$(v({},e._resolve),{[Cs]:i.title}):e._resolve;return da(()=>(e.data=Bh(e,e.parent,t).resolve,zA(r,e,n).pipe(z(o=>(e._resolvedData=o,e.data=v(v({},e.data),o),null)))))}function zA(e,n,t){let i=Dh(e);if(i.length===0)return H({});let r={};return Ve(i).pipe(xt(o=>UA(e[o],n,t).pipe(Kn(),ot(a=>{if(a instanceof ui)throw hs(new zi,a);r[o]=a}))),Nl(1),z(()=>r),yi(o=>kw(o)?ze:ca(o)))}function UA(e,n,t){let i=n._environmentInjector,r=jo(e,i),o=r.resolve?r.resolve(n,t):it(i,()=>r(n,t));return Es(o)}var zw=new _("");function Uw(e){return ut(n=>{let t=e(n);return t?Ve(t).pipe(z(()=>n)):H(n)})}var $h=(()=>{class e{buildTitle(t){let i,r=t.root;for(;r!==void 0;)i=this.getResolvedTitleForRoute(r)??i,r=r.children.find(o=>o.outlet===J);return i}getResolvedTitleForRoute(t){return t.data[Cs]}static \u0275fac=function(i){return new(i||e)};static \u0275prov=T({token:e,factory:()=>u(Hw)})}return e})(),Hw=(()=>{class e extends $h{title;constructor(t){super(),this.title=t}updateTitle(t){let i=this.buildTitle(t);i!==void 0&&this.title.setTitle(i)}static \u0275fac=function(i){return new(i||e)(F(Zx))};static \u0275prov=oe({token:e,factory:e.\u0275fac,providedIn:"root"})}return e})(),Vo=new _("",{factory:()=>({})}),Ms=new _(""),$w=(()=>{class e{componentLoaders=new WeakMap;childrenLoaders=new WeakMap;onLoadStartListener;onLoadEndListener;compiler=u(Gp);loadComponent(t,i){return ve(this,null,function*(){if(this.componentLoaders.get(i))return this.componentLoaders.get(i);if(i._loadedComponent)return Promise.resolve(i._loadedComponent);this.onLoadStartListener&&this.onLoadStartListener(i);let r=ve(this,null,function*(){try{let o=yield aw(it(t,()=>i.loadComponent())),a=yield qw(Zp(o));return this.onLoadEndListener&&this.onLoadEndListener(i),i._loadedComponent=a,a}finally{this.componentLoaders.delete(i)}});return this.componentLoaders.set(i,r),r})}loadChildren(t,i){if(this.childrenLoaders.get(i))return this.childrenLoaders.get(i);if(i._loadedRoutes)return Promise.resolve({routes:i._loadedRoutes,injector:i._loadedInjector});this.onLoadStartListener&&this.onLoadStartListener(i);let r=ve(this,null,function*(){try{let o=yield Gw(i,this.compiler,t,this.onLoadEndListener);return i._loadedRoutes=o.routes,i._loadedInjector=o.injector,i._loadedNgModuleFactory=o.factory,o}finally{this.childrenLoaders.delete(i)}});return this.childrenLoaders.set(i,r),r}static \u0275fac=function(i){return new(i||e)};static \u0275prov=T({token:e,factory:e.\u0275fac})}return e})();function Gw(e,n,t,i){return ve(this,null,function*(){let r=yield aw(it(t,()=>e.loadChildren())),o=yield qw(Zp(r)),a;o instanceof Uc||Array.isArray(o)?a=o:a=yield n.compileModuleAsync(o),i&&i(e);let s,l,c=!1,d;return Array.isArray(a)?(l=a,c=!0):(s=a.create(t).injector,d=a,l=s.get(Ms,[],{optional:!0,self:!0}).flat()),{routes:l.map(Uh),injector:s,factory:d}})}function qw(e){return ve(this,null,function*(){return e})}var Fd=(()=>{class e{static \u0275fac=function(i){return new(i||e)};static \u0275prov=T({token:e,factory:()=>u(HA)})}return e})(),HA=(()=>{class e{shouldProcessUrl(t){return!0}extract(t){return t}merge(t,i){return t}static \u0275fac=function(i){return new(i||e)};static \u0275prov=T({token:e,factory:e.\u0275fac})}return e})(),Ww=new _("");var $A=()=>{},Kw=new _(""),Yw=(()=>{class e{currentNavigation=A(null,{equal:()=>!1});currentTransition=null;lastSuccessfulNavigation=A(null);events=new k;transitionAbortWithErrorSubject=new k;configLoader=u($w);environmentInjector=u(Ge);destroyRef=u(Xe);urlSerializer=u(Lo);rootContexts=u(kr);location=u(Dr);inputBindingEnabled=u(Rd,{optional:!0})!==null;titleStrategy=u($h);options=u(Vo,{optional:!0})||{};paramsInheritanceStrategy=this.options.paramsInheritanceStrategy||Wk;urlHandlingStrategy=u(Fd);createViewTransition=u(Ww,{optional:!0});navigationErrorHandler=u(Kw,{optional:!0});routerResourcesFeature=u(zw,{optional:!0});navigationId=0;get hasRequestedNavigation(){return this.navigationId!==0}transitions;afterPreactivation=()=>H(void 0);rootComponentType=null;destroyed=!1;constructor(){let t=r=>this.events.next(new Cd(r)),i=r=>this.events.next(new Ed(r));this.configLoader.onLoadEndListener=i,this.configLoader.onLoadStartListener=t,this.destroyRef.onDestroy(()=>{this.destroyed=!0})}complete(){this.destroyed=!0,this.transitions?.complete()}handleNavigationRequest(t){let i=++this.navigationId;ne(()=>{this.transitions?.next($(v({},t),{extractedUrl:this.urlHandlingStrategy.extract(t.rawUrl),targetSnapshot:null,targetRouterState:null,guards:{canActivateChecks:[],canDeactivateChecks:[]},guardsResult:null,id:i,routesRecognizeHandler:{},beforeActivateHandler:{}}))})}setupNavigations(t){return this.transitions=new nt(null),this.transitions.pipe(Ae(i=>i!==null),ut(i=>{let r=!0,o=!1,a=new AbortController,s=()=>!o&&this.currentTransition?.id===i.id;return H(i).pipe(ut(l=>{if(this.navigationId>i.id)return this.cancelNavigationTransition(i,"",ht.SupersededByNewNavigation),ze;this.currentTransition=i;let c=this.lastSuccessfulNavigation();this.currentNavigation.set({id:l.id,initialUrl:l.rawUrl,extractedUrl:l.extractedUrl,targetBrowserUrl:typeof l.extras.browserUrl=="string"?this.urlSerializer.parse(l.extras.browserUrl):l.extras.browserUrl,trigger:l.source,extras:l.extras,previousNavigation:c?$(v({},c),{previousNavigation:null}):null,abort:()=>a.abort(),routesRecognizeHandler:l.routesRecognizeHandler,beforeActivateHandler:l.beforeActivateHandler});let d=!t.navigated||this.isUpdatingInternalState()||this.isUpdatedBrowserUrl(),m=l.extras.onSameUrlNavigation??t.onSameUrlNavigation;if(!d&&m!=="reload")return this.events.next(new di(l.id,this.urlSerializer.serialize(l.rawUrl),"",_s.IgnoredSameUrlNavigation)),l.resolve(!1),ze;if(this.urlHandlingStrategy.shouldProcessUrl(l.rawUrl))return H(l).pipe(ut(p=>(this.events.next(new Ar(p.id,this.urlSerializer.serialize(p.extractedUrl),p.source,p.restoredState)),p.id!==this.navigationId?ze:Promise.resolve(p))),jA(this.environmentInjector,this.configLoader,this.rootComponentType,t.config,this.urlSerializer,this.paramsInheritanceStrategy,a.signal),ot(p=>{i.targetSnapshot=p.targetSnapshot,i.urlAfterRedirects=p.urlAfterRedirects,this.currentNavigation.update(f=>(f.finalUrl=p.urlAfterRedirects,f)),this.events.next(new ws)}),ut(p=>Ve(i.routesRecognizeHandler.deferredHandle??H(void 0)).pipe(z(()=>p))),ot(()=>{let p=new xs(l.id,this.urlSerializer.serialize(l.extractedUrl),this.urlSerializer.serialize(l.urlAfterRedirects),l.targetSnapshot);this.events.next(p)}));if(d&&this.urlHandlingStrategy.shouldProcessUrl(l.currentRawUrl)){let{id:p,extractedUrl:f,source:h,restoredState:g,extras:D}=l,P=new Ar(p,this.urlSerializer.serialize(f),h,g);this.events.next(P);let w=Sw(this.rootComponentType,this.environmentInjector).snapshot;return this.currentTransition=i=$(v({},l),{targetSnapshot:w,urlAfterRedirects:f,extras:$(v({},D),{skipLocationChange:!1,replaceUrl:!1})}),this.currentNavigation.update(R=>(R.finalUrl=f,R)),H(i)}else return this.events.next(new di(l.id,this.urlSerializer.serialize(l.extractedUrl),"",_s.IgnoredByUrlHandlingStrategy)),l.resolve(!1),ze}),z(l=>{let c=new _d(l.id,this.urlSerializer.serialize(l.extractedUrl),this.urlSerializer.serialize(l.urlAfterRedirects),l.targetSnapshot);return this.events.next(c),this.currentTransition=i=$(v({},l),{guards:Jk(l.targetSnapshot,l.currentSnapshot,this.rootContexts)}),i}),dA(l=>this.events.next(l)),ut(l=>{if(i.guardsResult=l.guardsResult,l.guardsResult&&typeof l.guardsResult!="boolean")throw hs(this.urlSerializer,l.guardsResult);let c=new xd(l.id,this.urlSerializer.serialize(l.extractedUrl),this.urlSerializer.serialize(l.urlAfterRedirects),l.targetSnapshot,!!l.guardsResult);if(this.events.next(c),!s())return ze;if(!l.guardsResult)return this.cancelNavigationTransition(l,"",ht.GuardRejected),ze;if(l.guards.canActivateChecks.length===0)return H(l);let d=new wd(l.id,this.urlSerializer.serialize(l.extractedUrl),this.urlSerializer.serialize(l.urlAfterRedirects),l.targetSnapshot);if(this.events.next(d),!s())return ze;let m=!1;return H(l).pipe(VA(this.paramsInheritanceStrategy),ot({next:()=>{m=!0;let p=new Sd(l.id,this.urlSerializer.serialize(l.extractedUrl),this.urlSerializer.serialize(l.urlAfterRedirects),l.targetSnapshot);this.events.next(p)},complete:()=>{m||this.cancelNavigationTransition(l,"",ht.NoDataFromResolver)}}))}),ut(l=>{let{newlyCreatedRoutes:c,state:d}=Yk(t.routeReuseStrategy,l.targetSnapshot,l.currentRouterState);return this.currentTransition=i=l=$(v({},l),{targetRouterState:d,newlyCreatedRoutes:c}),this.currentNavigation.update(m=>(m.targetRouterState=d,m)),H(l)}),ut(l=>{let c=H(l).pipe(_A(this.configLoader));if(!this.routerResourcesFeature)return c;let d=H(l).pipe(this.routerResourcesFeature.setupAndRunResources(a.signal));return Qr([c,d]).pipe(z(()=>l))}),Uw(()=>this.afterPreactivation()),ut(()=>{let{currentSnapshot:l,targetSnapshot:c}=i,d=this.createViewTransition?.(this.environmentInjector,l.root,c.root,i.hasUAVisualTransition);return d?Ve(d).pipe(z(()=>i)):H(i)}),At(1),ut(l=>{r=!1,this.events.next(new Oo);let c=i.beforeActivateHandler.deferredHandle;return c?Ve(c.then(()=>l)):H(l)}),ot(l=>{new Fh(t.routeReuseStrategy,i.targetRouterState,i.currentRouterState,c=>this.events.next(c),this.inputBindingEnabled).activate(this.rootContexts),l.newlyCreatedRoutes?.clear(),s()&&(Zw(l.targetRouterState),o=!0,this.currentNavigation.update(c=>(c.abort=$A,c)),this.lastSuccessfulNavigation.set(ne(this.currentNavigation)),this.events.next(new Un(l.id,this.urlSerializer.serialize(l.extractedUrl),this.urlSerializer.serialize(l.urlAfterRedirects))),this.titleStrategy?.updateTitle(l.targetRouterState.snapshot),l.resolve(!0))}),Qe(Aw(a.signal).pipe(Ae(()=>!o&&r),ot(()=>{this.cancelNavigationTransition(i,a.signal.reason+"",ht.Aborted)}))),ot({complete:()=>{o=!0}}),Qe(this.transitionAbortWithErrorSubject.pipe(ot(l=>{throw l}))),or(()=>{a.abort(),o||this.cancelNavigationTransition(i,"",ht.SupersededByNewNavigation),this.currentTransition?.id===i.id&&(this.currentNavigation.set(null),this.currentTransition=null)}),yi(l=>{if(o=!0,iw(i),this.destroyed||this.environmentInjector.destroyed)return i.resolve(!1),ze;if(l instanceof ui&&(l=hs(this.urlSerializer,l)),Tw(l))this.events.next(new un(i.id,this.urlSerializer.serialize(i.extractedUrl),l.message,l.cancellationCode)),Xk(l)?this.events.next(new Fo(l.url,l.navigationBehaviorOptions)):i.resolve(!1);else{let c=new Rr(i.id,this.urlSerializer.serialize(i.extractedUrl),l,i.targetSnapshot??void 0);try{let d=it(this.environmentInjector,()=>this.navigationErrorHandler?.(c));if(d instanceof ui){let{message:m,cancellationCode:p}=hs(this.urlSerializer,d);this.events.next(new un(i.id,this.urlSerializer.serialize(i.extractedUrl),m,p)),this.events.next(new Fo(d.redirectTo,d.navigationBehaviorOptions))}else throw this.events.next(c),l}catch(d){this.options.resolveNavigationPromiseOnError?i.resolve(!1):i.reject(d)}}return ze}))}))}cancelNavigationTransition(t,i,r){if(iw(t),!this.destroyed&&!this.environmentInjector.destroyed){let o=new un(t.id,this.urlSerializer.serialize(t.extractedUrl),i,r);this.events.next(o)}t.resolve(!1)}isUpdatingInternalState(){return this.currentTransition?.extractedUrl.toString()!==this.currentTransition?.currentUrlTree.toString()}isUpdatedBrowserUrl(){let t=this.urlHandlingStrategy.extract(this.urlSerializer.parse(this.location.path(!0))),i=ne(this.currentNavigation),r=i?.targetBrowserUrl??i?.extractedUrl;return t.toString()!==r?.toString()&&!i?.extras.skipLocationChange}static \u0275fac=function(i){return new(i||e)};static \u0275prov=T({token:e,factory:e.\u0275fac})}return e})();function GA(e){return e!==ps}function iw(e){for(let n of e.newlyCreatedRoutes??[])n._localInjector?.destroy(),n._localInjector=void 0;Zw(e.targetRouterState)}function Zw(e){if(!e)return;let n=t=>{t.value.pending?.set(!1),t.children.forEach(n)};n(e._root)}var Qw=new _("");var Xw=(()=>{class e{static \u0275fac=function(i){return new(i||e)};static \u0275prov=T({token:e,factory:()=>u(qA)})}return e})(),kd=class{shouldDetach(n){return!1}store(n,t){}shouldAttach(n){return!1}retrieve(n){return null}shouldReuseRoute(n,t){return n.routeConfig===t.routeConfig}shouldDestroyInjector(n){return!0}},qA=(()=>{class e extends kd{static \u0275fac=function(i){return new(i||e)};static \u0275prov=T({token:e,factory:e.\u0275fac})}return e})(),Pd=(()=>{class e{urlSerializer=u(Lo);options=u(Vo,{optional:!0})||{};canceledNavigationResolution=this.options.canceledNavigationResolution||"replace";location=u(Dr);urlHandlingStrategy=u(Fd);urlUpdateStrategy=this.options.urlUpdateStrategy||"deferred";currentUrlTree=new Yt;getCurrentUrlTree(){return this.currentUrlTree}rawUrlTree=this.currentUrlTree;getRawUrlTree(){return this.rawUrlTree}createBrowserPath({finalUrl:t,initialUrl:i,targetBrowserUrl:r}){let o=t!==void 0?this.urlHandlingStrategy.merge(t,i):i,a=r??o;return a instanceof Yt?this.urlSerializer.serialize(a):a}routerUrlState(t){return t?.targetBrowserUrl===void 0||t?.finalUrl===void 0?{}:{\u0275routerUrl:this.urlSerializer.serialize(t.finalUrl)}}commitTransition({targetRouterState:t,finalUrl:i,initialUrl:r}){i&&t?(this.currentUrlTree=i,this.rawUrlTree=this.urlHandlingStrategy.merge(i,r),this.routerState=t):this.rawUrlTree=r}routerState=Sw(null,u(Ge));getRouterState(){return this.routerState}_stateMemento=this.createStateMemento();get stateMemento(){return this._stateMemento}updateStateMemento(){this._stateMemento=this.createStateMemento()}createStateMemento(){return{rawUrlTree:this.rawUrlTree,currentUrlTree:this.currentUrlTree,routerState:this.routerState}}restoredState(){return this.location.getState()}static \u0275fac=function(i){return new(i||e)};static \u0275prov=T({token:e,factory:()=>u(WA)})}return e})(),WA=(()=>{class e extends Pd{currentPageId=0;lastSuccessfulId=-1;get browserPageId(){return this.canceledNavigationResolution!=="computed"?this.currentPageId:this.restoredState()?.\u0275routerPageId??this.currentPageId}registerNonRouterCurrentEntryChangeListener(t){return this.location.subscribe(i=>{i.type==="popstate"&&setTimeout(()=>{t(i.url,i.state,"popstate",{replaceUrl:!0},i.hasUAVisualTransition)})})}handleRouterEvent(t,i){t instanceof Ar?this.updateStateMemento():t instanceof di?this.commitTransition(i):t instanceof xs?this.urlUpdateStrategy==="eager"&&(i.extras.skipLocationChange||this.setBrowserUrl(this.createBrowserPath(i),i)):t instanceof Oo?(this.commitTransition(i),this.urlUpdateStrategy==="deferred"&&!i.extras.skipLocationChange&&this.setBrowserUrl(this.createBrowserPath(i),i)):t instanceof un?Iw(t)?t.code===ht.Redirect&&this.routerState===i.targetRouterState&&this.resetInternalState(i):this.restoreHistory(i):t instanceof Rr?this.restoreHistory(i,!0):t instanceof Un&&(this.lastSuccessfulId=t.id,this.currentPageId=this.browserPageId)}setBrowserUrl(t,i){let{extras:r,id:o}=i,{replaceUrl:a,state:s}=r;if(this.location.isCurrentPathEqualTo(t)||a){let l=this.browserPageId,c=v(v({},s),this.generateNgRouterState(o,l,i));this.location.replaceState(t,"",c)}else{let l=v(v({},s),this.generateNgRouterState(o,this.browserPageId+1,i));this.location.go(t,"",l)}}restoreHistory(t,i=!1){if(this.canceledNavigationResolution==="computed"){let r=this.browserPageId,o=this.currentPageId-r;o!==0&&this.lastSuccessfulId!==-1?this.location.historyGo(o):this.getCurrentUrlTree()===t.finalUrl&&o===0&&(this.resetInternalState(t),this.resetUrlToCurrentUrlTree())}else this.canceledNavigationResolution==="replace"&&(i&&this.resetInternalState(t),this.resetUrlToCurrentUrlTree())}resetInternalState({finalUrl:t}){this.routerState=this.stateMemento.routerState,this.currentUrlTree=this.stateMemento.currentUrlTree,this.rawUrlTree=this.urlHandlingStrategy.merge(this.currentUrlTree,t??this.rawUrlTree)}resetUrlToCurrentUrlTree(){this.location.replaceState(this.urlSerializer.serialize(this.getRawUrlTree()),"",this.generateNgRouterState(this.lastSuccessfulId,this.currentPageId))}generateNgRouterState(t,i,r){return this.canceledNavigationResolution==="computed"?v({navigationId:t,\u0275routerPageId:i},this.routerUrlState(r)):v({navigationId:t},this.routerUrlState(r))}static \u0275fac=function(i){return new(i||e)};static \u0275prov=T({token:e,factory:e.\u0275fac})}return e})();function Gh(e,n){e.events.pipe(Ae(t=>t instanceof Un||t instanceof un||t instanceof Rr||t instanceof di),z(t=>t instanceof Un||t instanceof di?0:(t instanceof un?t.code===ht.Redirect||t.code===ht.SupersededByNewNavigation:!1)?2:1),Ae(t=>t!==2),At(1)).subscribe(()=>{n()})}var Bo=(()=>{class e{get currentUrlTree(){return this.stateManager.getCurrentUrlTree()}get rawUrlTree(){return this.stateManager.getRawUrlTree()}disposed=!1;nonRouterCurrentEntryChangeSubscription;console=u($c);stateManager=u(Pd);options=u(Vo,{optional:!0})||{};pendingTasks=u(ni);urlUpdateStrategy=this.options.urlUpdateStrategy||"deferred";navigationTransitions=u(Yw);urlSerializer=u(Lo);location=u(Dr);urlHandlingStrategy=u(Fd);injector=u(Ge);_events=new k;get events(){return this._events}get routerState(){return this.stateManager.getRouterState()}navigated=!1;routeReuseStrategy=u(Xw);injectorCleanup=u(Qw,{optional:!0});onSameUrlNavigation=this.options.onSameUrlNavigation||"ignore";config=u(Ms,{optional:!0})?.flat()??[];componentInputBindingEnabled=!!u(Rd,{optional:!0});currentNavigation=this.navigationTransitions.currentNavigation.asReadonly();constructor(){this.resetConfig(this.config),this.subscribeToNavigationEvents(),this.eventsSubscription.add(this.navigationTransitions.setupNavigations(this).subscribe({error:()=>{}}))}eventsSubscription=new pe;subscribeToNavigationEvents(){let t=this.navigationTransitions.events.subscribe(i=>{try{let r=this.navigationTransitions.currentTransition,o=ne(this.navigationTransitions.currentNavigation);if(r!==null&&o!==null){if(this.stateManager.handleRouterEvent(i,o),i instanceof un&&i.code!==ht.Redirect&&i.code!==ht.SupersededByNewNavigation)this.navigated=!0;else if(i instanceof Un)this.navigated=!0,this.injectorCleanup?.(this.routeReuseStrategy,this.routerState,this.config);else if(i instanceof Fo){let a=i.navigationBehaviorOptions,s=this.urlHandlingStrategy.merge(i.url,r.currentRawUrl),l=v({scroll:r.extras.scroll,focusReset:r.extras.focusReset,browserUrl:r.extras.browserUrl,info:r.extras.info,skipLocationChange:r.extras.skipLocationChange,replaceUrl:r.extras.replaceUrl||this.urlUpdateStrategy==="eager"||GA(r.source)},a);this.scheduleNavigation(s,ps,null,l,r.hasUAVisualTransition,{resolve:r.resolve,reject:r.reject,promise:r.promise})}}Kk(i)&&this._events.next(i)}catch(r){this.navigationTransitions.transitionAbortWithErrorSubject.next(r)}});this.eventsSubscription.add(t)}resetRootComponentType(t){this.routerState.root.component=t,this.navigationTransitions.rootComponentType=t}initialNavigation(){this.setUpLocationChangeListener(),this.navigationTransitions.hasRequestedNavigation||this.navigateToSyncWithBrowser(this.location.path(!0),ps,this.stateManager.restoredState(),{replaceUrl:!0})}setUpLocationChangeListener(){this.nonRouterCurrentEntryChangeSubscription??=this.stateManager.registerNonRouterCurrentEntryChangeListener((t,i,r,o,a)=>{this.navigateToSyncWithBrowser(t,r,i,o,a)})}navigateToSyncWithBrowser(t,i,r,o,a){let s=r?.navigationId?r:null,l=r?.\u0275routerUrl??t;if(r?.\u0275routerUrl&&(o=$(v({},o),{browserUrl:t})),r){let d=v({},r);delete d.navigationId,delete d.\u0275routerPageId,delete d.\u0275routerUrl,Object.keys(d).length!==0&&(o.state=d)}let c=this.parseUrl(l);this.scheduleNavigation(c,i,s,o,a).catch(d=>{this.disposed||this.injector.get(Ht)(d)})}get url(){return this.serializeUrl(this.currentUrlTree)}getCurrentNavigation(){return ne(this.navigationTransitions.currentNavigation)}get lastSuccessfulNavigation(){return this.navigationTransitions.lastSuccessfulNavigation}resetConfig(t){this.config=t.map(Uh),this.navigated=!1}ngOnDestroy(){this.dispose()}dispose(){this._events.unsubscribe(),this.navigationTransitions.complete(),this.nonRouterCurrentEntryChangeSubscription?.unsubscribe(),this.nonRouterCurrentEntryChangeSubscription=void 0,this.disposed=!0,this.eventsSubscription.unsubscribe()}createUrlTree(t,i={}){let{relativeTo:r,queryParams:o,fragment:a,queryParamsHandling:s,preserveFragment:l}=i,c=l?this.currentUrlTree.fragment:a,d=null;switch(s??this.options.defaultQueryParamsHandling){case"merge":d=v(v({},this.currentUrlTree.queryParams),o);break;case"preserve":d=this.currentUrlTree.queryParams;break;default:d=o||null}let m;try{let p=r?r.snapshot:this.routerState.snapshot.root;m=vw(p)}catch(p){(typeof t[0]!="string"||t[0][0]!=="/")&&(t=[]),m=this.currentUrlTree.root}return yw(m,t,d,c??null,this.urlSerializer)}navigateByUrl(t,i={skipLocationChange:!1}){let r=Ui(t)?t:this.parseUrl(t),o=this.urlHandlingStrategy.merge(r,this.rawUrlTree);return this.scheduleNavigation(o,ps,null,i)}navigate(t,i={skipLocationChange:!1}){return KA(t),this.navigateByUrl(this.createUrlTree(t,i),i)}serializeUrl(t){return this.urlSerializer.serialize(t)}parseUrl(t){try{return this.urlSerializer.parse(t)}catch(i){return this.console.warn(hn(4018,!1)),this.urlSerializer.parse("/")}}isActive(t,i){let r;if(i===!0?r=v({},lw):i===!1?r=v({},pd):r=v(v({},pd),i),Ui(t))return Ih(this.currentUrlTree,t,r);let o=this.parseUrl(t);return Ih(this.currentUrlTree,o,r)}scheduleNavigation(t,i,r,o,a,s){if(this.disposed)return Promise.resolve(!1);let l,c,d;s?(l=s.resolve,c=s.reject,d=s.promise):d=new Promise((p,f)=>{l=p,c=f});let m=this.pendingTasks.add();return Gh(this,()=>{queueMicrotask(()=>this.pendingTasks.remove(m))}),this.navigationTransitions.handleNavigationRequest({source:i,restoredState:r,currentUrlTree:this.currentUrlTree,currentRawUrl:this.currentUrlTree,rawUrl:t,extras:o,hasUAVisualTransition:a,resolve:l,reject:c,promise:d,currentSnapshot:this.routerState.snapshot,currentRouterState:this.routerState}),d.catch(Promise.reject.bind(Promise))}static \u0275fac=function(i){return new(i||e)};static \u0275prov=T({token:e,factory:e.\u0275fac})}return e})();function KA(e){for(let n=0;n<e.length;n++)if(e[n]==null)throw new E(4008,!1)}var QA=(()=>{class e{router=u(Bo);stateManager=u(Pd);fragment=A("");queryParams=A({});path=A("");serializer=u(Lo);constructor(){this.updateState(),this.router.events?.subscribe(t=>{t instanceof Un&&this.updateState()})}updateState(){let{fragment:t,root:i,queryParams:r}=this.stateManager.getCurrentUrlTree();this.fragment.set(t),this.queryParams.set(r),this.path.set(this.serializer.serialize(new Yt(i)))}static \u0275fac=function(i){return new(i||e)};static \u0275prov=T({token:e,factory:e.\u0275fac})}return e})(),Hn=(()=>{class e{router;route;tabIndexAttribute;renderer;el;locationStrategy;hrefAttributeValue=u(new Li("href"),{optional:!0});reactiveHref=Qc(()=>{if(!this.isAnchorElement)return this.hrefAttributeValue;this.reactiveRouterState.path(),this._preserveFragment()&&this.reactiveRouterState.fragment();let t=i=>i==="preserve"||i==="merge";return(t(this._queryParamsHandling())||t(this.options?.defaultQueryParamsHandling))&&this.reactiveRouterState.queryParams(),this.computeHref(this.createUrlTree())});get href(){return ne(this.reactiveHref)}set href(t){this.reactiveHref.set(t)}set target(t){this._target.set(t)}get target(){return ne(this._target)}_target=A(void 0);set queryParams(t){this._queryParams.set(t)}get queryParams(){return ne(this._queryParams)}_queryParams=A(void 0,{equal:()=>!1});set fragment(t){this._fragment.set(t)}get fragment(){return ne(this._fragment)}_fragment=A(void 0);set queryParamsHandling(t){this._queryParamsHandling.set(t)}get queryParamsHandling(){return ne(this._queryParamsHandling)}_queryParamsHandling=A(void 0);set state(t){this._state.set(t)}get state(){return ne(this._state)}_state=A(void 0,{equal:()=>!1});set info(t){this._info.set(t)}get info(){return ne(this._info)}_info=A(void 0,{equal:()=>!1});set relativeTo(t){this._relativeTo.set(t)}get relativeTo(){return ne(this._relativeTo)}_relativeTo=A(void 0);set preserveFragment(t){this._preserveFragment.set(t)}get preserveFragment(){return ne(this._preserveFragment)}_preserveFragment=A(!1);set skipLocationChange(t){this._skipLocationChange.set(t)}get skipLocationChange(){return ne(this._skipLocationChange)}_skipLocationChange=A(!1);set replaceUrl(t){this._replaceUrl.set(t)}get replaceUrl(){return ne(this._replaceUrl)}_replaceUrl=A(!1);browserUrl=Kt(void 0);scroll=Kt(void 0);isAnchorElement;onChanges=new k;applicationErrorHandler=u(Ht);options=u(Vo,{optional:!0});reactiveRouterState=u(QA);constructor(t,i,r,o,a,s){this.router=t,this.route=i,this.tabIndexAttribute=r,this.renderer=o,this.el=a,this.locationStrategy=s;let l=a.nativeElement.tagName?.toLowerCase();this.isAnchorElement=l==="a"||l==="area"||!!(typeof customElements=="object"&&customElements.get(l)?.observedAttributes?.includes?.("href"))}setTabIndexIfNotOnNativeEl(t){this.tabIndexAttribute!=null||this.isAnchorElement||this.applyAttributeValue("tabindex",t)}ngOnChanges(t){this.onChanges.next(this)}routerLinkInput=A(null);set routerLink(t){t==null?(this.routerLinkInput.set(null),this.setTabIndexIfNotOnNativeEl(null)):(Ui(t)?this.routerLinkInput.set(t):this.routerLinkInput.set(Array.isArray(t)?t:[t]),this.setTabIndexIfNotOnNativeEl("0"))}onClick(t,i,r,o,a){let s=this.urlTree;if(s===null||this.isAnchorElement&&(t!==0||i||r||o||a||typeof this.target=="string"&&this.target!="_self"))return!0;let l=this.browserUrl(),c=this.scroll(),d=v(v({skipLocationChange:this.skipLocationChange,replaceUrl:this.replaceUrl,state:this.state,info:this.info},l!==void 0&&{browserUrl:l}),c!==void 0&&{scroll:c});return this.router.navigateByUrl(s,d)?.catch(m=>{this.applicationErrorHandler(m)}),!this.isAnchorElement}ngOnDestroy(){}applyAttributeValue(t,i){let r=this.renderer,o=this.el.nativeElement;i!==null?r.setAttribute(o,t,i):r.removeAttribute(o,t)}createUrlTree(){let t=this.routerLinkInput();return t===null||!this.router.createUrlTree?null:Ui(t)?t:this.router.createUrlTree(t,{relativeTo:this._relativeTo()!==void 0?this._relativeTo():this.route,queryParams:this._queryParams(),fragment:this._fragment(),queryParamsHandling:this._queryParamsHandling(),preserveFragment:this._preserveFragment()})}get urlTree(){return ne(()=>this.createUrlTree())}computeHref(t){return t!==null&&this.locationStrategy?this.locationStrategy?.prepareExternalUrl(this.router.serializeUrl(t))??"":null}static \u0275fac=function(i){return new(i||e)(he(Bo),he(Sn),$a("tabindex"),he(Ue),he(W),he(Do))};static \u0275dir=M({type:e,selectors:[["","routerLink",""]],hostVars:2,hostBindings:function(i,r){i&1&&be("click",function(a){return r.onClick(a.button,a.ctrlKey,a.shiftKey,a.altKey,a.metaKey)}),i&2&&Ee("href",r.reactiveHref(),lp)("target",r._target())},inputs:{target:"target",queryParams:"queryParams",fragment:"fragment",queryParamsHandling:"queryParamsHandling",state:"state",info:"info",relativeTo:"relativeTo",preserveFragment:[2,"preserveFragment","preserveFragment",we],skipLocationChange:[2,"skipLocationChange","skipLocationChange",we],replaceUrl:[2,"replaceUrl","replaceUrl",we],browserUrl:[1,"browserUrl"],scroll:[1,"scroll"],routerLink:"routerLink"},features:[Je]})}return e})();var XA=new _("");function qh(e,...n){return Di([{provide:Ms,multi:!0,useValue:e},{provide:Sn,useFactory:JA},{provide:Ja,multi:!0,useFactory:eR},n.map(t=>t.\u0275providers)])}function JA(){return u(Bo).routerState.root}function eR(){let e=u(ke);return n=>{let t=e.get(Fn);if(n!==t.components[0])return;let i=e.get(Bo),r=e.get(tR);e.get(nR)===1&&i.initialNavigation(),e.get(iR,null,{optional:!0})?.setUpPreloading(),e.get(XA,null,{optional:!0})?.init(),i.resetRootComponentType(t.componentTypes[0]),r.closed||(r.next(),r.complete(),r.unsubscribe())}}var tR=new _("",{factory:()=>new k}),nR=new _("",{factory:()=>1});var iR=new _("");var Wh;try{Wh=typeof Intl<"u"&&Intl.v8BreakIterator}catch(e){Wh=!1}var Ye=(()=>{class e{_platformId=u(vr);isBrowser=this._platformId?kx(this._platformId):typeof document=="object"&&!!document;EDGE=this.isBrowser&&/(edge)/i.test(navigator.userAgent);TRIDENT=this.isBrowser&&/(msie|trident)/i.test(navigator.userAgent);BLINK=this.isBrowser&&!!(window.chrome||Wh)&&typeof CSS<"u"&&!this.EDGE&&!this.TRIDENT;WEBKIT=this.isBrowser&&/AppleWebKit/i.test(navigator.userAgent)&&!this.BLINK&&!this.EDGE&&!this.TRIDENT;IOS=this.isBrowser&&/iPad|iPhone|iPod/.test(navigator.userAgent)&&!("MSStream"in window);FIREFOX=this.isBrowser&&/(firefox|minefield)/i.test(navigator.userAgent);ANDROID=this.isBrowser&&/android/i.test(navigator.userAgent)&&!this.TRIDENT;SAFARI=this.isBrowser&&/safari/i.test(navigator.userAgent)&&this.WEBKIT;static \u0275fac=function(i){return new(i||e)};static \u0275prov=T({token:e,factory:e.\u0275fac})}return e})();var Kh;function Jw(){if(Kh==null){let e=typeof document<"u"?document.head:null;Kh=!!(e&&(e.createShadowRoot||e.attachShadow))}return Kh}function Yh(e){if(Jw()){let n=e.getRootNode?e.getRootNode():null;if(typeof ShadowRoot<"u"&&ShadowRoot&&n instanceof ShadowRoot)return n}return null}function Ld(){let e=typeof document<"u"&&document?document.activeElement:null;for(;e&&e.shadowRoot;){let n=e.shadowRoot.activeElement;if(n===e)break;e=n}return e}function Cn(e){if(e.composedPath)try{return e.composedPath()[0]}catch(n){}return e.target}var Ns;function e0(){if(Ns==null&&typeof window<"u")try{window.addEventListener("test",null,Object.defineProperty({},"passive",{get:()=>Ns=!0}))}finally{Ns=Ns||!1}return Ns}function zo(e){return e0()?e:!!e.capture}var Uo,t0=["color","button","checkbox","date","datetime-local","email","file","hidden","image","month","number","password","radio","range","reset","search","submit","tel","text","time","url","week"];function Zh(){if(Uo)return Uo;if(typeof document!="object"||!document)return Uo=new Set(t0),Uo;let e=document.createElement("input");return Uo=new Set(t0.filter(n=>(e.setAttribute("type",n),e.type===n))),Uo}var rR=new _("cdk-dir-doc",{providedIn:"root",factory:()=>u(se)}),oR=/^(ar|ckb|dv|he|iw|fa|nqo|ps|sd|ug|ur|yi|.*[-_](Adlm|Arab|Hebr|Nkoo|Rohg|Thaa))(?!.*[-_](Latn|Cyrl)($|-|_))($|-|_)/i;function n0(e){let n=e?.toLowerCase()||"";return n==="auto"&&typeof navigator<"u"&&navigator?.language?oR.test(navigator.language)?"rtl":"ltr":n==="rtl"?"rtl":"ltr"}var Ts=(()=>{class e{get value(){return this.valueSignal()}valueSignal=A("ltr");change=new te;constructor(){let t=u(rR,{optional:!0});if(t){let i=t.body?t.body.dir:null,r=t.documentElement?t.documentElement.dir:null;this.valueSignal.set(n0(i||r||"ltr"))}}ngOnDestroy(){this.change.complete()}static \u0275fac=function(i){return new(i||e)};static \u0275prov=T({token:e,factory:e.\u0275fac})}return e})();var ct=(()=>{class e{static \u0275fac=function(i){return new(i||e)};static \u0275mod=ge({type:e});static \u0275inj=fe({})}return e})();var aR=(()=>{class e{static \u0275fac=function(i){return new(i||e)};static \u0275dir=M({type:e,selectors:[["mat-toolbar-row"]],hostAttrs:[1,"mat-toolbar-row"],exportAs:["matToolbarRow"]})}return e})(),jd=(()=>{class e{_elementRef=u(W);_platform=u(Ye);_document=u(se);color;_toolbarRows;ngAfterViewInit(){this._platform.isBrowser&&(this._checkToolbarMixedModes(),this._toolbarRows.changes.subscribe(()=>this._checkToolbarMixedModes()))}_checkToolbarMixedModes(){this._toolbarRows.length}static \u0275fac=function(i){return new(i||e)};static \u0275cmp=(function(){let t=["*",[["mat-toolbar-row"]]];return j({type:e,selectors:[["mat-toolbar"]],contentQueries:function(o,a,s){if(o&1&&rt(s,aR,5),o&2){let l;Q(l=X())&&(a._toolbarRows=l)}},hostAttrs:[1,"mat-toolbar"],hostVars:6,hostBindings:function(o,a){o&2&&(wn(a.color?"mat-"+a.color:""),Z("mat-toolbar-multiple-rows",a._toolbarRows.length>0)("mat-toolbar-single-row",a._toolbarRows.length===0))},inputs:{color:"color"},exportAs:["matToolbar"],ngContentSelectors:["*","mat-toolbar-row"],decls:2,vars:0,template:function(o,a){o&1&&(Oe(t),U(0),U(1,1))},styles:[`.mat-toolbar {
  background: var(--%NS%mat-toolbar-container-background-color, var(--%NS%mat-sys-surface));
  color: var(--%NS%mat-toolbar-container-text-color, var(--%NS%mat-sys-on-surface));
}
.mat-toolbar, .mat-toolbar h1, .mat-toolbar h2, .mat-toolbar h3, .mat-toolbar h4, .mat-toolbar h5, .mat-toolbar h6 {
  font-family: var(--%NS%mat-toolbar-title-text-font, var(--%NS%mat-sys-title-large-font));
  font-size: var(--%NS%mat-toolbar-title-text-size, var(--%NS%mat-sys-title-large-size));
  line-height: var(--%NS%mat-toolbar-title-text-line-height, var(--%NS%mat-sys-title-large-line-height));
  font-weight: var(--%NS%mat-toolbar-title-text-weight, var(--%NS%mat-sys-title-large-weight));
  letter-spacing: var(--%NS%mat-toolbar-title-text-tracking, var(--%NS%mat-sys-title-large-tracking));
  margin: 0;
}
@media (forced-colors: active) {
  .mat-toolbar {
    outline: solid 1px;
  }
}
.mat-toolbar .mat-form-field-underline,
.mat-toolbar .mat-form-field-ripple,
.mat-toolbar .mat-focused .mat-form-field-ripple {
  background-color: currentColor;
}
.mat-toolbar .mat-form-field-label,
.mat-toolbar .mat-focused .mat-form-field-label,
.mat-toolbar .mat-select-value,
.mat-toolbar .mat-select-arrow,
.mat-toolbar .mat-form-field.mat-focused .mat-select-arrow {
  color: inherit;
}
.mat-toolbar .mat-input-element {
  caret-color: currentColor;
}
.mat-toolbar .mat-mdc-button-base.mat-mdc-button-base.mat-unthemed {
  --%NS%mat-button-text-label-text-color: var(--%NS%mat-toolbar-container-text-color, var(--%NS%mat-sys-on-surface));
  --%NS%mat-button-outlined-label-text-color: var(--%NS%mat-toolbar-container-text-color, var(--%NS%mat-sys-on-surface));
}

.mat-toolbar-row, .mat-toolbar-single-row {
  display: flex;
  box-sizing: border-box;
  padding: 0 16px;
  width: 100%;
  flex-direction: row;
  align-items: center;
  white-space: nowrap;
  height: var(--%NS%mat-toolbar-standard-height, 64px);
}
@media (max-width: 599px) {
  .mat-toolbar-row, .mat-toolbar-single-row {
    height: var(--%NS%mat-toolbar-mobile-height, 56px);
  }
}

.mat-toolbar-multiple-rows {
  display: flex;
  box-sizing: border-box;
  flex-direction: column;
  width: 100%;
  min-height: var(--%NS%mat-toolbar-standard-height, 64px);
}
@media (max-width: 599px) {
  .mat-toolbar-multiple-rows {
    min-height: var(--%NS%mat-toolbar-mobile-height, 56px);
  }
}
`],encapsulation:2})})()}return e})();var Vd=(()=>{class e{static \u0275fac=function(i){return new(i||e)};static \u0275mod=ge({type:e});static \u0275inj=fe({imports:[ct]})}return e})();var Bd=class e{static \u0275fac=function(t){return new(t||e)};static \u0275cmp=j({type:e,selectors:[["app-borat-footer"]],decls:5,vars:0,consts:[[1,"footer"],[1,"spacer"],[1,"provided"]],template:function(t,i){t&1&&(b(0,"mat-toolbar",0),He(1,"span")(2,"span",1),b(3,"div",2),x(4,"Provided by the School of Computing Science at University of Glasgow."),y()())},dependencies:[Vd,jd],styles:[".footer[_ngcontent-%COMP%]{--%NS%mat-toolbar-container-background-color: var(--%NS%mat-sys-primary-container);--%NS%mat-toolbar-container-text-color: var(--%NS%mat-sys-primary);--%NS%mat-toolbar-standard-height: 44px;--%NS%mat-toolbar-mobile-height: 44px;--%NS%mat-toolbar-title-text-font: var(--%NS%mat-sys-title-small-font);--%NS%mat-toolbar-title-text-line-height: var(--%NS%mat-sys-title-small-line-height);--%NS%mat-toolbar-title-text-size: var(--%NS%mat-sys-title-small-size);--%NS%mat-toolbar-title-text-tracking: var(--%NS%mat-sys-title-small-tracking);--%NS%mat-toolbar-title-text-weight: var(--%NS%mat-sys-title-small-weight)}.spacer[_ngcontent-%COMP%]{flex:1 1 auto}"]})};function ks(e){return e.buttons===0||e.detail===0}function As(e){let n=e.touches&&e.touches[0]||e.changedTouches&&e.changedTouches[0];return!!n&&n.identifier===-1&&(n.radiusX==null||n.radiusX===1)&&(n.radiusY==null||n.radiusY===1)}function Qt(e){return e instanceof W?e.nativeElement:e}var r0=new _("cdk-input-modality-detector-options"),o0={ignoreKeys:[18,17,224,91,16]},a0=650,Qh={passive:!0,capture:!0},s0=(()=>{class e{_platform=u(Ye);_listenerCleanups;modalityDetected;modalityChanged;get mostRecentModality(){return this._modality.value}_mostRecentTarget=null;_modality=new nt(null);_options;_lastTouchMs=0;_onKeydown=t=>{this._options?.ignoreKeys?.some(i=>i===t.keyCode)||(this._modality.next("keyboard"),this._mostRecentTarget=Cn(t))};_onMousedown=t=>{Date.now()-this._lastTouchMs<a0||(this._modality.next(ks(t)?"keyboard":"mouse"),this._mostRecentTarget=Cn(t))};_onTouchstart=t=>{if(As(t)){this._modality.next("keyboard");return}this._lastTouchMs=Date.now(),this._modality.next("touch"),this._mostRecentTarget=Cn(t)};constructor(){let t=u(q),i=u(se),r=u(r0,{optional:!0});if(this._options=v(v({},o0),r),this.modalityDetected=this._modality.pipe(fa(1)),this.modalityChanged=this.modalityDetected.pipe(Xu()),this._platform.isBrowser){let o=u(qt).createRenderer(null,null);this._listenerCleanups=t.runOutsideAngular(()=>[o.listen(i,"keydown",this._onKeydown,Qh),o.listen(i,"mousedown",this._onMousedown,Qh),o.listen(i,"touchstart",this._onTouchstart,Qh)])}}ngOnDestroy(){this._modality.complete(),this._listenerCleanups?.forEach(t=>t())}static \u0275fac=function(i){return new(i||e)};static \u0275prov=T({token:e,factory:e.\u0275fac})}return e})(),Rs=(function(e){return e[e.IMMEDIATE=0]="IMMEDIATE",e[e.EVENTUAL=1]="EVENTUAL",e})(Rs||{}),l0=new _("cdk-focus-monitor-default-options"),zd=zo({passive:!0,capture:!0}),Or=(()=>{class e{_ngZone=u(q);_platform=u(Ye);_inputModalityDetector=u(s0);_origin=null;_lastFocusOrigin=null;_windowFocused=!1;_windowFocusTimeoutId;_originTimeoutId;_originFromTouchInteraction=!1;_elementInfo=new Map;_monitoredElementCount=0;_rootNodeFocusListenerCount=new Map;_detectionMode;_windowFocusListener=()=>{this._windowFocused=!0,this._windowFocusTimeoutId=setTimeout(()=>this._windowFocused=!1)};_document=u(se);_stopInputModalityDetector=new k;constructor(){let t=u(l0,{optional:!0});this._detectionMode=t?.detectionMode||Rs.IMMEDIATE}_rootNodeFocusAndBlurListener=t=>{let i=Cn(t);for(let r=i;r;r=r.parentElement)t.type==="focus"?this._onFocus(t,r):this._onBlur(t,r)};monitor(t,i=!1){let r=Qt(t);if(!this._platform.isBrowser||r.nodeType!==1)return H();let o=Yh(r)||this._document,a=this._elementInfo.get(r);if(a)return i&&(a.checkChildren=!0),a.subject;let s={checkChildren:i,subject:new k,rootNode:o};return this._elementInfo.set(r,s),this._registerGlobalListeners(s),s.subject}stopMonitoring(t){let i=Qt(t),r=this._elementInfo.get(i);r&&(r.subject.complete(),this._setClasses(i),this._elementInfo.delete(i),this._removeGlobalListeners(r))}focusVia(t,i,r){let o=Qt(t),a=this._document.activeElement;o===a?this._getClosestElementsInfo(o).forEach(([s,l])=>this._originChanged(s,i,l)):(this._setOrigin(i),typeof o.focus=="function"&&o.focus(r))}ngOnDestroy(){this._elementInfo.forEach((t,i)=>this.stopMonitoring(i))}_getWindow(){return this._document.defaultView||window}_getFocusOrigin(t){return this._origin?this._originFromTouchInteraction?this._shouldBeAttributedToTouch(t)?"touch":"program":this._origin:this._windowFocused&&this._lastFocusOrigin?this._lastFocusOrigin:t&&this._isLastInteractionFromInputLabel(t)?"mouse":"program"}_shouldBeAttributedToTouch(t){return this._detectionMode===Rs.EVENTUAL||!!t?.contains(this._inputModalityDetector._mostRecentTarget)}_setClasses(t,i){t.classList.toggle("cdk-focused",!!i),t.classList.toggle("cdk-touch-focused",i==="touch"),t.classList.toggle("cdk-keyboard-focused",i==="keyboard"),t.classList.toggle("cdk-mouse-focused",i==="mouse"),t.classList.toggle("cdk-program-focused",i==="program")}_setOrigin(t,i=!1){this._ngZone.runOutsideAngular(()=>{if(this._origin=t,this._originFromTouchInteraction=t==="touch"&&i,this._detectionMode===Rs.IMMEDIATE){clearTimeout(this._originTimeoutId);let r=this._originFromTouchInteraction?a0:1;this._originTimeoutId=setTimeout(()=>this._origin=null,r)}})}_onFocus(t,i){let r=this._elementInfo.get(i),o=Cn(t);!r||!r.checkChildren&&i!==o||this._originChanged(i,this._getFocusOrigin(o),r)}_onBlur(t,i){let r=this._elementInfo.get(i);!r||r.checkChildren&&t.relatedTarget instanceof Node&&i.contains(t.relatedTarget)||(this._setClasses(i),this._emitOrigin(r,null))}_emitOrigin(t,i){t.subject.observers.length&&this._ngZone.run(()=>t.subject.next(i))}_registerGlobalListeners(t){if(!this._platform.isBrowser)return;let i=t.rootNode,r=this._rootNodeFocusListenerCount.get(i)||0;r||this._ngZone.runOutsideAngular(()=>{i.addEventListener("focus",this._rootNodeFocusAndBlurListener,zd),i.addEventListener("blur",this._rootNodeFocusAndBlurListener,zd)}),this._rootNodeFocusListenerCount.set(i,r+1),++this._monitoredElementCount===1&&(this._ngZone.runOutsideAngular(()=>{this._getWindow().addEventListener("focus",this._windowFocusListener)}),this._inputModalityDetector.modalityDetected.pipe(Qe(this._stopInputModalityDetector)).subscribe(o=>{this._setOrigin(o,!0)}))}_removeGlobalListeners(t){let i=t.rootNode;if(this._rootNodeFocusListenerCount.has(i)){let r=this._rootNodeFocusListenerCount.get(i);r>1?this._rootNodeFocusListenerCount.set(i,r-1):(i.removeEventListener("focus",this._rootNodeFocusAndBlurListener,zd),i.removeEventListener("blur",this._rootNodeFocusAndBlurListener,zd),this._rootNodeFocusListenerCount.delete(i))}--this._monitoredElementCount||(this._getWindow().removeEventListener("focus",this._windowFocusListener),this._stopInputModalityDetector.next(),clearTimeout(this._windowFocusTimeoutId),clearTimeout(this._originTimeoutId))}_originChanged(t,i,r){this._setClasses(t,i),this._emitOrigin(r,i),this._lastFocusOrigin=i}_getClosestElementsInfo(t){let i=[];return this._elementInfo.forEach((r,o)=>{(o===t||r.checkChildren&&o.contains(t))&&i.push([o,r])}),i}_isLastInteractionFromInputLabel(t){let{_mostRecentTarget:i,mostRecentModality:r}=this._inputModalityDetector;if(r!=="mouse"||!i||i===t||t.nodeName!=="INPUT"&&t.nodeName!=="TEXTAREA"||t.disabled)return!1;let o=t.labels;if(o){for(let a=0;a<o.length;a++)if(o[a].contains(i))return!0}return!1}static \u0275fac=function(i){return new(i||e)};static \u0275prov=T({token:e,factory:e.\u0275fac})}return e})();var Ud=new WeakMap,Xt=(()=>{class e{_appRef;_injector=u(ke);_environmentInjector=u(Ge);load(t){let i=this._appRef=this._appRef||this._injector.get(Fn),r=Ud.get(i);r||(r={loaders:new Set,refs:[]},Ud.set(i,r),i.onDestroy(()=>{Ud.get(i)?.refs.forEach(o=>o.destroy()),Ud.delete(i)})),r.loaders.has(t)||(r.loaders.add(t),r.refs.push(Xp(t,{environmentInjector:this._environmentInjector})))}static \u0275fac=function(i){return new(i||e)};static \u0275prov=T({token:e,factory:e.\u0275fac})}return e})();var Xh=(()=>{class e{static \u0275fac=function(i){return new(i||e)};static \u0275cmp=j({type:e,selectors:[["ng-component"]],exportAs:["cdkVisuallyHidden"],decls:0,vars:0,template:function(i,r){},styles:[`.cdk-visually-hidden {
  border: 0;
  clip: rect(0 0 0 0);
  height: 1px;
  margin: -1px;
  overflow: hidden;
  padding: 0;
  position: absolute;
  width: 1px;
  white-space: nowrap;
  outline: 0;
  -webkit-appearance: none;
  -moz-appearance: none;
  left: 0;
}
[dir=rtl] .cdk-visually-hidden {
  left: auto;
  right: 0;
}
`],encapsulation:2})}return e})();function Jh(e){return Array.isArray(e)?e:[e]}var c0=new Set,Fr,Hd=(()=>{class e{_platform=u(Ye);_nonce=u(ki,{optional:!0});_matchMedia;constructor(){this._matchMedia=this._platform.isBrowser&&window.matchMedia?window.matchMedia.bind(window):lR}matchMedia(t){return(this._platform.WEBKIT||this._platform.BLINK)&&sR(t,this._nonce),this._matchMedia(t)}static \u0275fac=function(i){return new(i||e)};static \u0275prov=T({token:e,factory:e.\u0275fac})}return e})();function sR(e,n){if(!c0.has(e))try{Fr||(Fr=document.createElement("style"),n&&Fr.setAttribute("nonce",n),Fr.setAttribute("type","text/css"),document.head.appendChild(Fr)),Fr.sheet&&(Fr.sheet.insertRule(`@media ${e.replace(/[{}]/g,"")} {body{ }}`,0),c0.add(e))}catch(t){console.error(t)}}function lR(e){return{matches:e==="all"||e==="",media:e,addListener:()=>{},removeListener:()=>{}}}var eg=(()=>{class e{_mediaMatcher=u(Hd);_zone=u(q);_queries=new Map;_destroySubject=new k;ngOnDestroy(){this._destroySubject.next(),this._destroySubject.complete()}isMatched(t){return d0(Jh(t)).some(r=>this._registerQuery(r).mql.matches)}observe(t){let r=d0(Jh(t)).map(a=>this._registerQuery(a).observable),o=Qr(r);return o=vi(o.pipe(At(1)),o.pipe(fa(1),rr(0))),o.pipe(z(a=>{let s={matches:!1,breakpoints:{}};return a.forEach(({matches:l,query:c})=>{s.matches=s.matches||l,s.breakpoints[c]=l}),s}))}_registerQuery(t){if(this._queries.has(t))return this._queries.get(t);let i=this._mediaMatcher.matchMedia(t),o={observable:new Y(a=>{let s=l=>this._zone.run(()=>a.next(l));return i.addListener(s),()=>{i.removeListener(s)}}).pipe(dt(i),z(({matches:a})=>({query:t,matches:a})),Qe(this._destroySubject)),mql:i};return this._queries.set(t,o),o}static \u0275fac=function(i){return new(i||e)};static \u0275prov=T({token:e,factory:e.\u0275fac})}return e})();function d0(e){return e.map(n=>n.split(",")).reduce((n,t)=>n.concat(t)).map(n=>n.trim())}function Os(e,n=0){return u0(e)?Number(e):arguments.length===2?n:0}function u0(e){return!isNaN(parseFloat(e))&&!isNaN(Number(e))}function cR(e){if(e.type==="characterData"&&e.target instanceof Comment)return!0;if(e.type==="childList"){for(let n=0;n<e.addedNodes.length;n++)if(!(e.addedNodes[n]instanceof Comment))return!1;for(let n=0;n<e.removedNodes.length;n++)if(!(e.removedNodes[n]instanceof Comment))return!1;return!0}return!1}var dR=(()=>{class e{create(t){return typeof MutationObserver>"u"?null:new MutationObserver(t)}static \u0275fac=function(i){return new(i||e)};static \u0275prov=T({token:e,factory:e.\u0275fac})}return e})(),uR=(()=>{class e{_mutationObserverFactory=u(dR);_observedElements=new Map;_ngZone=u(q);ngOnDestroy(){this._observedElements.forEach((t,i)=>this._cleanupObserver(i))}observe(t){let i=Qt(t);return new Y(r=>{let a=this._observeElement(i).pipe(z(s=>s.filter(l=>!cR(l))),Ae(s=>!!s.length)).subscribe(s=>{this._ngZone.run(()=>{r.next(s)})});return()=>{a.unsubscribe(),this._unobserveElement(i)}})}_observeElement(t){return this._ngZone.runOutsideAngular(()=>{if(this._observedElements.has(t))this._observedElements.get(t).count++;else{let i=new k,r=this._mutationObserverFactory.create(o=>i.next(o));r&&r.observe(t,{characterData:!0,childList:!0,subtree:!0}),this._observedElements.set(t,{observer:r,stream:i,count:1})}return this._observedElements.get(t).stream})}_unobserveElement(t){this._observedElements.has(t)&&(this._observedElements.get(t).count--,this._observedElements.get(t).count||this._cleanupObserver(t))}_cleanupObserver(t){if(this._observedElements.has(t)){let{observer:i,stream:r}=this._observedElements.get(t);i&&i.disconnect(),r.complete(),this._observedElements.delete(t)}}static \u0275fac=function(i){return new(i||e)};static \u0275prov=T({token:e,factory:e.\u0275fac})}return e})(),m0=(()=>{class e{_contentObserver=u(uR);_elementRef=u(W);event=new te;get disabled(){return this._disabled}set disabled(t){this._disabled=t,this._disabled?this._unsubscribe():this._subscribe()}_disabled=!1;get debounce(){return this._debounce}set debounce(t){this._debounce=Os(t),this._subscribe()}_debounce;_currentSubscription=null;ngAfterContentInit(){!this._currentSubscription&&!this.disabled&&this._subscribe()}ngOnDestroy(){this._unsubscribe()}_subscribe(){this._unsubscribe();let t=this._contentObserver.observe(this._elementRef);this._currentSubscription=(this.debounce?t.pipe(rr(this.debounce)):t).subscribe(this.event)}_unsubscribe(){this._currentSubscription?.unsubscribe()}static \u0275fac=function(i){return new(i||e)};static \u0275dir=M({type:e,selectors:[["","cdkObserveContent",""]],inputs:{disabled:[2,"cdkObserveContentDisabled","disabled",we],debounce:"debounce"},outputs:{event:"cdkObserveContent"},exportAs:["cdkObserveContent"]})}return e})();var $d;function mR(){if($d===void 0&&($d=null,typeof window<"u")){let e=window;if(e.trustedTypes!==void 0)try{$d=e.trustedTypes.createPolicy("angular#components",{createHTML:n=>n})}catch(n){console.error(n)}}return $d}function Ho(e){return mR()?.createHTML(e)||e}var fR=200,Gd=class{_letterKeyStream=new k;_items=[];_selectedItemIndex=-1;_pressedLetters=[];_skipPredicateFn;_selectedItem=new k;selectedItem=this._selectedItem;constructor(n,t){let i=typeof t?.debounceInterval=="number"?t.debounceInterval:fR;t?.skipPredicate&&(this._skipPredicateFn=t.skipPredicate),this.setItems(n),this._setupKeyHandler(i)}destroy(){this._pressedLetters=[],this._letterKeyStream.complete(),this._selectedItem.complete()}setCurrentSelectedItemIndex(n){this._selectedItemIndex=n}setItems(n){this._items=n}handleKey(n){let t=n.keyCode;n.key&&n.key.length===1?this._letterKeyStream.next(n.key.toLocaleUpperCase()):(t>=65&&t<=90||t>=48&&t<=57)&&this._letterKeyStream.next(String.fromCharCode(t))}isTyping(){return this._pressedLetters.length>0}reset(){this._pressedLetters=[]}_setupKeyHandler(n){this._letterKeyStream.pipe(ot(t=>this._pressedLetters.push(t)),rr(n),Ae(()=>this._pressedLetters.length>0),z(()=>this._pressedLetters.join("").toLocaleUpperCase())).subscribe(t=>{for(let i=1;i<this._items.length+1;i++){let r=(this._selectedItemIndex+i)%this._items.length,o=this._items[r];if(!this._skipPredicateFn?.(o)&&o.getLabel?.().toLocaleUpperCase().trim().indexOf(t)===0){this._selectedItem.next(o);break}}this._pressedLetters=[]})}};function $o(e,...n){return n.length?n.some(t=>e[t]):e.altKey||e.shiftKey||e.ctrlKey||e.metaKey}var qd=class{_items;_activeItemIndex=A(-1);_activeItem=A(null);_wrap=!1;_typeaheadSubscription=pe.EMPTY;_itemChangesSubscription;_vertical=!0;_horizontal=null;_allowedModifierKeys=[];_homeAndEnd=!1;_pageUpAndDown={enabled:!1,delta:10};_effectRef;_typeahead;_skipPredicateFn=n=>n.disabled;constructor(n,t){this._items=n,n instanceof Ot?this._itemChangesSubscription=n.changes.subscribe(i=>this._itemsChanged(i.toArray())):$t(n)&&(this._effectRef=on(()=>this._itemsChanged(n()),{injector:t}))}tabOut=new k;change=new k;skipPredicate(n){return this._skipPredicateFn=n,this}withWrap(n=!0){return this._wrap=n,this}withVerticalOrientation(n=!0){return this._vertical=n,this}withHorizontalOrientation(n){return this._horizontal=n,this}withAllowedModifierKeys(n){return this._allowedModifierKeys=n,this}withTypeAhead(n=200){this._typeaheadSubscription.unsubscribe();let t=this._getItemsArray();return this._typeahead=new Gd(t,{debounceInterval:typeof n=="number"?n:void 0,skipPredicate:i=>this._skipPredicateFn(i)}),this._typeaheadSubscription=this._typeahead.selectedItem.subscribe(i=>{this.setActiveItem(i)}),this}cancelTypeahead(){return this._typeahead?.reset(),this}withHomeAndEnd(n=!0){return this._homeAndEnd=n,this}withPageUpDown(n=!0,t=10){return this._pageUpAndDown={enabled:n,delta:t},this}setActiveItem(n){let t=this._activeItem();this.updateActiveItem(n),this._activeItem()!==t&&this.change.next(this._activeItemIndex())}onKeydown(n){let t=n.keyCode,r=["altKey","ctrlKey","metaKey","shiftKey"].every(o=>!n[o]||this._allowedModifierKeys.indexOf(o)>-1);switch(t){case 9:this.tabOut.next();return;case 40:if(this._vertical&&r){this.setNextItemActive();break}else return;case 38:if(this._vertical&&r){this.setPreviousItemActive();break}else return;case 39:if(this._horizontal&&r){this._horizontal==="rtl"?this.setPreviousItemActive():this.setNextItemActive();break}else return;case 37:if(this._horizontal&&r){this._horizontal==="rtl"?this.setNextItemActive():this.setPreviousItemActive();break}else return;case 36:if(this._homeAndEnd&&r){this.setFirstItemActive();break}else return;case 35:if(this._homeAndEnd&&r){this.setLastItemActive();break}else return;case 33:if(this._pageUpAndDown.enabled&&r){let o=this._activeItemIndex()-this._pageUpAndDown.delta;this._setActiveItemByIndex(o>0?o:0,1);break}else return;case 34:if(this._pageUpAndDown.enabled&&r){let o=this._activeItemIndex()+this._pageUpAndDown.delta,a=this._getItemsArray().length;this._setActiveItemByIndex(o<a?o:a-1,-1);break}else return;default:(r||$o(n,"shiftKey"))&&this._typeahead?.handleKey(n);return}this._typeahead?.reset(),n.preventDefault()}get activeItemIndex(){return this._activeItemIndex()}get activeItem(){return this._activeItem()}isTyping(){return!!this._typeahead&&this._typeahead.isTyping()}setFirstItemActive(){this._setActiveItemByIndex(0,1)}setLastItemActive(){this._setActiveItemByIndex(this._getItemsArray().length-1,-1)}setNextItemActive(){this._activeItemIndex()<0?this.setFirstItemActive():this._setActiveItemByDelta(1)}setPreviousItemActive(){this._activeItemIndex()<0&&this._wrap?this.setLastItemActive():this._setActiveItemByDelta(-1)}updateActiveItem(n){let t=this._getItemsArray(),i=typeof n=="number"?n:t.indexOf(n),r=t[i];this._activeItem.set(r??null),this._activeItemIndex.set(i),this._typeahead?.setCurrentSelectedItemIndex(i)}destroy(){this._typeaheadSubscription.unsubscribe(),this._itemChangesSubscription?.unsubscribe(),this._effectRef?.destroy(),this._typeahead?.destroy(),this.tabOut.complete(),this.change.complete()}_setActiveItemByDelta(n){this._wrap?this._setActiveInWrapMode(n):this._setActiveInDefaultMode(n)}_setActiveInWrapMode(n){let t=this._getItemsArray();for(let i=1;i<=t.length;i++){let r=(this._activeItemIndex()+n*i+t.length)%t.length,o=t[r];if(!this._skipPredicateFn(o)){this.setActiveItem(r);return}}}_setActiveInDefaultMode(n){this._setActiveItemByIndex(this._activeItemIndex()+n,n)}_setActiveItemByIndex(n,t){let i=this._getItemsArray();if(i[n]){for(;this._skipPredicateFn(i[n]);)if(n+=t,!i[n])return;this.setActiveItem(n)}}_getItemsArray(){return $t(this._items)?this._items():this._items instanceof Ot?this._items.toArray():this._items}_itemsChanged(n){this._typeahead?.setItems(n);let t=this._activeItem();if(t){let i=n.indexOf(t);i>-1&&i!==this._activeItemIndex()&&(this._activeItemIndex.set(i),this._typeahead?.setCurrentSelectedItemIndex(i))}}};var Pr=class extends qd{_origin="program";setFocusOrigin(n){return this._origin=n,this}setActiveItem(n){super.setActiveItem(n),this.activeItem&&this.activeItem.focus(this._origin)}};var f0=new Map,Nt=class e{_appId=u(br);static _infix=`a${Math.floor(Math.random()*1e5).toString()}`;getId(n,t=!1){this._appId!=="ng"&&(n+=this._appId);let i=f0.get(n);return i===void 0?i=0:i++,f0.set(n,i),`${n}${t?e._infix+"-":""}${i}`}static \u0275fac=function(t){return new(t||e)};static \u0275prov=T({token:e,factory:e.\u0275fac})};var pR=new _("MATERIAL_ANIMATIONS"),p0=null;function hR(){return u(pR,{optional:!0})?.animationsDisabled||u(nf,{optional:!0})==="NoopAnimations"?"di-disabled":(p0??=u(Hd).matchMedia("(prefers-reduced-motion)").matches,p0?"reduced-motion":"enabled")}function Lt(){return hR()!=="enabled"}function mn(e){return e!=null&&`${e}`!="false"}var fn=(function(e){return e[e.FADING_IN=0]="FADING_IN",e[e.VISIBLE=1]="VISIBLE",e[e.FADING_OUT=2]="FADING_OUT",e[e.HIDDEN=3]="HIDDEN",e})(fn||{}),tg=class{_renderer;element;config;_animationForciblyDisabledThroughCss;state=fn.HIDDEN;constructor(n,t,i,r=!1){this._renderer=n,this.element=t,this.config=i,this._animationForciblyDisabledThroughCss=r}fadeOut(){this._renderer.fadeOutRipple(this)}},h0=zo({passive:!0,capture:!0}),ng=class{_events=new Map;addHandler(n,t,i,r){let o=this._events.get(t);if(o){let a=o.get(i);a?a.add(r):o.set(i,new Set([r]))}else this._events.set(t,new Map([[i,new Set([r])]])),n.runOutsideAngular(()=>{document.addEventListener(t,this._delegateEventHandler,h0)})}removeHandler(n,t,i){let r=this._events.get(n);if(!r)return;let o=r.get(t);o&&(o.delete(i),o.size===0&&r.delete(t),r.size===0&&(this._events.delete(n),document.removeEventListener(n,this._delegateEventHandler,h0)))}_delegateEventHandler=n=>{let t=Cn(n);t&&this._events.get(n.type)?.forEach((i,r)=>{(r===t||r.contains(t))&&i.forEach(o=>o.handleEvent(n))})}},Fs={enterDuration:225,exitDuration:150},gR=800,g0=zo({passive:!0,capture:!0}),b0=["mousedown","touchstart"],v0=["mouseup","mouseleave","touchend","touchcancel"],bR=(()=>{class e{static \u0275fac=function(i){return new(i||e)};static \u0275cmp=j({type:e,selectors:[["ng-component"]],hostAttrs:["mat-ripple-style-loader",""],decls:0,vars:0,template:function(i,r){},styles:[`.mat-ripple {
  overflow: hidden;
  position: relative;
}
.mat-ripple:not(:empty) {
  transform: translateZ(0);
}

.mat-ripple.mat-ripple-unbounded {
  overflow: visible;
}

.mat-ripple-element {
  position: absolute;
  border-radius: 50%;
  pointer-events: none;
  transition: opacity, transform 0ms cubic-bezier(0, 0, 0.2, 1);
  transform: scale3d(0, 0, 0);
  background-color: var(--%NS%mat-ripple-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 10%, transparent));
}
@media (forced-colors: active) {
  .mat-ripple-element {
    display: none;
  }
}
.cdk-drag-preview .mat-ripple-element, .cdk-drag-placeholder .mat-ripple-element {
  display: none;
}
`],encapsulation:2})}return e})(),Lr=class e{_target;_ngZone;_platform;_containerElement;_triggerElement=null;_isPointerDown=!1;_activeRipples=new Map;_mostRecentTransientRipple=null;_lastTouchStartEvent;_pointerUpEventsRegistered=!1;_containerRect=null;static _eventManager=new ng;constructor(n,t,i,r,o){this._target=n,this._ngZone=t,this._platform=r,r.isBrowser&&(this._containerElement=Qt(i)),o&&o.get(Xt).load(bR)}fadeInRipple(n,t,i={}){let r=this._containerRect=this._containerRect||this._containerElement.getBoundingClientRect(),o=v(v({},Fs),i.animation);i.centered&&(n=r.left+r.width/2,t=r.top+r.height/2);let a=i.radius||vR(n,t,r),s=n-r.left,l=t-r.top,c=o.enterDuration,d=document.createElement("div");d.classList.add("mat-ripple-element"),d.style.left=`${s-a}px`,d.style.top=`${l-a}px`,d.style.height=`${a*2}px`,d.style.width=`${a*2}px`,i.color!=null&&(d.style.backgroundColor=i.color),d.style.transitionDuration=`${c}ms`,this._containerElement.appendChild(d);let m=window.getComputedStyle(d),p=m.transitionProperty,f=m.transitionDuration,h=p==="none"||f==="0s"||f==="0s, 0s"||r.width===0&&r.height===0,g=new tg(this,d,i,h);d.style.transform="scale3d(1, 1, 1)",g.state=fn.FADING_IN,i.persistent||(this._mostRecentTransientRipple=g);let D=null;return!h&&(c||o.exitDuration)&&this._ngZone.runOutsideAngular(()=>{let P=()=>{D&&(D.fallbackTimer=null),clearTimeout(R),this._finishRippleTransition(g)},w=()=>this._destroyRipple(g),R=setTimeout(w,c+100);d.addEventListener("transitionend",P),d.addEventListener("transitioncancel",w),D={onTransitionEnd:P,onTransitionCancel:w,fallbackTimer:R}}),this._activeRipples.set(g,D),(h||!c)&&this._finishRippleTransition(g),g}fadeOutRipple(n){if(n.state===fn.FADING_OUT||n.state===fn.HIDDEN)return;let t=n.element,i=v(v({},Fs),n.config.animation);t.style.transitionDuration=`${i.exitDuration}ms`,t.style.opacity="0",n.state=fn.FADING_OUT,(n._animationForciblyDisabledThroughCss||!i.exitDuration)&&this._finishRippleTransition(n)}fadeOutAll(){this._getActiveRipples().forEach(n=>n.fadeOut())}fadeOutAllNonPersistent(){this._getActiveRipples().forEach(n=>{n.config.persistent||n.fadeOut()})}setupTriggerEvents(n){let t=Qt(n);!this._platform.isBrowser||!t||t===this._triggerElement||(this._removeTriggerEvents(),this._triggerElement=t,b0.forEach(i=>{e._eventManager.addHandler(this._ngZone,i,t,this)}))}handleEvent(n){n.type==="mousedown"?this._onMousedown(n):n.type==="touchstart"?this._onTouchStart(n):this._onPointerUp(),this._pointerUpEventsRegistered||(this._ngZone.runOutsideAngular(()=>{v0.forEach(t=>{this._triggerElement.addEventListener(t,this,g0)})}),this._pointerUpEventsRegistered=!0)}_finishRippleTransition(n){n.state===fn.FADING_IN?this._startFadeOutTransition(n):n.state===fn.FADING_OUT&&this._destroyRipple(n)}_startFadeOutTransition(n){let t=n===this._mostRecentTransientRipple,{persistent:i}=n.config;n.state=fn.VISIBLE,!i&&(!t||!this._isPointerDown)&&n.fadeOut()}_destroyRipple(n){let t=this._activeRipples.get(n)??null;this._activeRipples.delete(n),this._activeRipples.size||(this._containerRect=null),n===this._mostRecentTransientRipple&&(this._mostRecentTransientRipple=null),n.state=fn.HIDDEN,t!==null&&(n.element.removeEventListener("transitionend",t.onTransitionEnd),n.element.removeEventListener("transitioncancel",t.onTransitionCancel),t.fallbackTimer!==null&&clearTimeout(t.fallbackTimer)),n.element.remove()}_onMousedown(n){let t=ks(n),i=this._lastTouchStartEvent&&Date.now()<this._lastTouchStartEvent+gR;!this._target.rippleDisabled&&!t&&!i&&(this._isPointerDown=!0,this.fadeInRipple(n.clientX,n.clientY,this._target.rippleConfig))}_onTouchStart(n){if(!this._target.rippleDisabled&&!As(n)){this._lastTouchStartEvent=Date.now(),this._isPointerDown=!0;let t=n.changedTouches;if(t)for(let i=0;i<t.length;i++)this.fadeInRipple(t[i].clientX,t[i].clientY,this._target.rippleConfig)}}_onPointerUp(){this._isPointerDown&&(this._isPointerDown=!1,this._getActiveRipples().forEach(n=>{let t=n.state===fn.VISIBLE||n.config.terminateOnPointerUp&&n.state===fn.FADING_IN;!n.config.persistent&&t&&n.fadeOut()}))}_getActiveRipples(){return Array.from(this._activeRipples.keys())}_removeTriggerEvents(){let n=this._triggerElement;n&&(b0.forEach(t=>e._eventManager.removeHandler(t,n,this)),this._pointerUpEventsRegistered&&(v0.forEach(t=>n.removeEventListener(t,this,g0)),this._pointerUpEventsRegistered=!1))}};function vR(e,n,t){let i=Math.max(Math.abs(e-t.left),Math.abs(e-t.right)),r=Math.max(Math.abs(n-t.top),Math.abs(n-t.bottom));return Math.sqrt(i*i+r*r)}var Ps=new _("mat-ripple-global-options"),y0=(()=>{class e{_elementRef=u(W);_animationsDisabled=Lt();color;unbounded=!1;centered=!1;radius=0;animation;get disabled(){return this._disabled}set disabled(t){t&&this.fadeOutAllNonPersistent(),this._disabled=t,this._setupTriggerEventsIfEnabled()}_disabled=!1;get trigger(){return this._trigger||this._elementRef.nativeElement}set trigger(t){this._trigger=t,this._setupTriggerEventsIfEnabled()}_trigger;_rippleRenderer;_globalOptions;_isInitialized=!1;constructor(){let t=u(q),i=u(Ye),r=u(Ps,{optional:!0}),o=u(ke);this._globalOptions=r||{},this._rippleRenderer=new Lr(this,t,this._elementRef,i,o)}ngOnInit(){this._isInitialized=!0,this._setupTriggerEventsIfEnabled()}ngOnDestroy(){this._rippleRenderer._removeTriggerEvents()}fadeOutAll(){this._rippleRenderer.fadeOutAll()}fadeOutAllNonPersistent(){this._rippleRenderer.fadeOutAllNonPersistent()}get rippleConfig(){return{centered:this.centered,radius:this.radius,color:this.color,animation:v(v(v({},this._globalOptions.animation),this._animationsDisabled?{enterDuration:0,exitDuration:0}:{}),this.animation),terminateOnPointerUp:this._globalOptions.terminateOnPointerUp}}get rippleDisabled(){return this.disabled||!!this._globalOptions.disabled}_setupTriggerEventsIfEnabled(){!this.disabled&&this._isInitialized&&this._rippleRenderer.setupTriggerEvents(this.trigger)}launch(t,i=0,r){return typeof t=="number"?this._rippleRenderer.fadeInRipple(t,i,v(v({},this.rippleConfig),r)):this._rippleRenderer.fadeInRipple(0,0,v(v({},this.rippleConfig),t))}static \u0275fac=function(i){return new(i||e)};static \u0275dir=M({type:e,selectors:[["","mat-ripple",""],["","matRipple",""]],hostAttrs:[1,"mat-ripple"],hostVars:2,hostBindings:function(i,r){i&2&&Z("mat-ripple-unbounded",r.unbounded)},inputs:{color:[0,"matRippleColor","color"],unbounded:[0,"matRippleUnbounded","unbounded"],centered:[0,"matRippleCentered","centered"],radius:[0,"matRippleRadius","radius"],animation:[0,"matRippleAnimation","animation"],disabled:[0,"matRippleDisabled","disabled"],trigger:[0,"matRippleTrigger","trigger"]},exportAs:["matRipple"]})}return e})();var yR={capture:!0},_R=["focus","mousedown","mouseenter","touchstart"],ig="mat-ripple-loader-uninitialized",rg="mat-ripple-loader-class-name",_0="mat-ripple-loader-centered",Wd="mat-ripple-loader-disabled",x0=(()=>{class e{_document=u(se);_animationsDisabled=Lt();_globalRippleOptions=u(Ps,{optional:!0});_platform=u(Ye);_ngZone=u(q);_injector=u(ke);_eventCleanups;_hosts=new Map;constructor(){let t=u(qt).createRenderer(null,null);this._eventCleanups=this._ngZone.runOutsideAngular(()=>_R.map(i=>t.listen(this._document,i,this._onInteraction,yR)))}ngOnDestroy(){let t=this._hosts.keys();for(let i of t)this.destroyRipple(i);this._eventCleanups.forEach(i=>i())}configureRipple(t,i){t.setAttribute(ig,this._globalRippleOptions?.namespace??""),(i.className||!t.hasAttribute(rg))&&t.setAttribute(rg,i.className||""),i.centered&&t.setAttribute(_0,""),i.disabled&&t.setAttribute(Wd,"")}setDisabled(t,i){let r=this._hosts.get(t);if(r){let o=i||this._isGloballyDisabled();r.target.rippleDisabled=o,!o&&!r.hasSetUpEvents&&(r.hasSetUpEvents=!0,r.renderer.setupTriggerEvents(t))}else i?t.setAttribute(Wd,""):t.removeAttribute(Wd)}_onInteraction=t=>{let i=Cn(t);if(i instanceof HTMLElement){let r=i.closest(`[${ig}="${this._globalRippleOptions?.namespace??""}"]`);r&&this._createRipple(r)}};_createRipple(t){if(!this._document||this._hosts.has(t))return;t.querySelector(".mat-ripple")?.remove();let i=this._document.createElement("span");i.classList.add("mat-ripple",t.getAttribute(rg)),t.append(i);let r=this._globalRippleOptions,o=this._animationsDisabled?0:r?.animation?.enterDuration??Fs.enterDuration,a=this._animationsDisabled?0:r?.animation?.exitDuration??Fs.exitDuration,s={rippleDisabled:this._isGloballyDisabled()||t.hasAttribute(Wd),rippleConfig:{centered:t.hasAttribute(_0),terminateOnPointerUp:r?.terminateOnPointerUp,animation:{enterDuration:o,exitDuration:a}}},l=new Lr(s,this._ngZone,i,this._platform,this._injector),c=!s.rippleDisabled;c&&l.setupTriggerEvents(t),this._hosts.set(t,{target:s,renderer:l,hasSetUpEvents:c}),t.removeAttribute(ig)}_isGloballyDisabled(){return this._animationsDisabled||!!this._globalRippleOptions?.disabled}destroyRipple(t){let i=this._hosts.get(t);i&&(i.renderer._removeTriggerEvents(),this._hosts.delete(t))}static \u0275fac=function(i){return new(i||e)};static \u0275prov=T({token:e,factory:e.\u0275fac})}return e})();var Hi=(()=>{class e{static \u0275fac=function(i){return new(i||e)};static \u0275cmp=j({type:e,selectors:[["structural-styles"]],decls:0,vars:0,template:function(i,r){},styles:[`.mat-focus-indicator {
  position: relative;
}
.mat-focus-indicator::before {
  top: 0;
  left: 0;
  right: 0;
  bottom: 0;
  position: absolute;
  box-sizing: border-box;
  pointer-events: none;
  display: var(--%NS%mat-focus-indicator-display, none);
  border-width: var(--%NS%mat-focus-indicator-border-width, 3px);
  border-style: var(--%NS%mat-focus-indicator-border-style, solid);
  border-color: var(--%NS%mat-focus-indicator-border-color, transparent);
  border-radius: var(--%NS%mat-focus-indicator-border-radius, 4px);
}
.mat-focus-indicator:focus-visible::before {
  content: "";
}

@media (forced-colors: active) {
  html {
    --%NS%mat-focus-indicator-display: block;
    --%NS%mat-focus-indicator-fallback-border-style: none;
  }
}
`],encapsulation:2})}return e})();var xR=new _("MAT_BUTTON_CONFIG");function w0(e){return e==null?void 0:Eo(e)}var Kd=(()=>{class e{_elementRef=u(W);_ngZone=u(q);_animationsDisabled=Lt();_config=u(xR,{optional:!0});_focusMonitor=u(Or);_cleanupClick;_renderer=u(Ue);_rippleLoader=u(x0);_isAnchor;_isFab=!1;color;get disableRipple(){return this._disableRipple}set disableRipple(t){this._disableRipple=t,this._updateRippleDisabled()}_disableRipple=!1;get disabled(){return this._disabled}set disabled(t){this._disabled=t,this._updateRippleDisabled()}_disabled=!1;ariaDisabled;disabledInteractive;tabIndex;set _tabindex(t){this.tabIndex=t}showProgress=Kt(!1,{transform:we});constructor(){u(Xt).load(Hi);let t=this._elementRef.nativeElement;this._isAnchor=t.tagName==="A",this.disabledInteractive=this._config?.disabledInteractive??!1,this.color=this._config?.color??null,this._rippleLoader?.configureRipple(t,{className:"mat-mdc-button-ripple"})}ngAfterViewInit(){this._focusMonitor.monitor(this._elementRef,!0),this._isAnchor&&this._setupAsAnchor()}ngOnDestroy(){this._cleanupClick?.(),this._focusMonitor.stopMonitoring(this._elementRef),this._rippleLoader?.destroyRipple(this._elementRef.nativeElement)}focus(t="program",i){t?this._focusMonitor.focusVia(this._elementRef.nativeElement,t,i):this._elementRef.nativeElement.focus(i)}_getAriaDisabled(){return this.ariaDisabled!=null?this.ariaDisabled:this._isAnchor?this.disabled||null:this.disabled&&this.disabledInteractive?!0:null}_getDisabledAttribute(){return this.disabledInteractive||!this.disabled?null:!0}_updateRippleDisabled(){this._rippleLoader?.setDisabled(this._elementRef.nativeElement,this.disableRipple||this.disabled)}_getTabIndex(){return this._isAnchor?this.disabled&&!this.disabledInteractive?-1:this.tabIndex:this.tabIndex}_setupAsAnchor(){this._cleanupClick=this._ngZone.runOutsideAngular(()=>this._renderer.listen(this._elementRef.nativeElement,"click",t=>{this.disabled&&(t.preventDefault(),t.stopImmediatePropagation())}))}static \u0275fac=function(i){return new(i||e)};static \u0275dir=M({type:e,hostAttrs:[1,"mat-mdc-button-base"],hostVars:15,hostBindings:function(i,r){i&2&&(Ee("disabled",r._getDisabledAttribute())("aria-disabled",r._getAriaDisabled())("tabindex",r._getTabIndex()),wn(r.color?"mat-"+r.color:""),Z("mat-mdc-button-progress-indicator-shown",r.showProgress())("mat-mdc-button-disabled",r.disabled)("mat-mdc-button-disabled-interactive",r.disabledInteractive)("mat-unthemed",!r.color)("_mat-animation-noopable",r._animationsDisabled))},inputs:{color:"color",disableRipple:[2,"disableRipple","disableRipple",we],disabled:[2,"disabled","disabled",we],ariaDisabled:[2,"aria-disabled","ariaDisabled",we],disabledInteractive:[2,"disabledInteractive","disabledInteractive",we],tabIndex:[2,"tabIndex","tabIndex",w0],_tabindex:[2,"tabindex","_tabindex",w0],showProgress:[1,"showProgress"]}})}return e})();var S0=new Map([["text",["mat-mdc-button"]],["filled",["mdc-button--unelevated","mat-mdc-unelevated-button"]],["elevated",["mdc-button--raised","mat-mdc-raised-button"]],["outlined",["mdc-button--outlined","mat-mdc-outlined-button"]],["tonal",["mat-tonal-button"]]]),En=(()=>{class e extends Kd{get appearance(){return this._appearance}set appearance(t){this.setAppearance(t||this._config?.defaultAppearance||"text")}_appearance=null;constructor(){super();let t=wR(this._elementRef.nativeElement);t&&this.setAppearance(t)}setAppearance(t){if(t===this._appearance)return;let i=this._elementRef.nativeElement.classList,r=this._appearance?S0.get(this._appearance):null,o=S0.get(t);r&&i.remove(...r),i.add(...o),this._appearance=t}static \u0275fac=function(i){return new(i||e)};static \u0275cmp=(function(){let t=[[["",8,"material-icons",3,"iconPositionEnd",""],["mat-icon",3,"iconPositionEnd",""],["","matButtonIcon","",3,"iconPositionEnd",""],["",8,"material-symbols-outlined",3,"iconPositionEnd",""],["",8,"material-symbols-rounded",3,"iconPositionEnd",""],["",8,"material-symbols-sharp",3,"iconPositionEnd",""]],"*",[["","iconPositionEnd","",8,"material-icons"],["mat-icon","iconPositionEnd",""],["","matButtonIcon","","iconPositionEnd",""],["","iconPositionEnd","",8,"material-symbols-outlined"],["","iconPositionEnd","",8,"material-symbols-rounded"],["","iconPositionEnd","",8,"material-symbols-sharp"]],[["","progressIndicator",""]]],i=[".material-icons:not([iconPositionEnd]), mat-icon:not([iconPositionEnd]), [matButtonIcon]:not([iconPositionEnd]), .material-symbols-outlined:not([iconPositionEnd]), .material-symbols-rounded:not([iconPositionEnd]), .material-symbols-sharp:not([iconPositionEnd])","*",".material-icons[iconPositionEnd], mat-icon[iconPositionEnd], [matButtonIcon][iconPositionEnd], .material-symbols-outlined[iconPositionEnd], .material-symbols-rounded[iconPositionEnd], .material-symbols-sharp[iconPositionEnd]","[progressIndicator]"];function r(o,a){o&1&&(xe(0,"div",2),U(1,3),Ce())}return j({type:e,selectors:[["button","matButton",""],["a","matButton",""],["button","mat-button",""],["button","mat-raised-button",""],["button","mat-flat-button",""],["button","mat-stroked-button",""],["a","mat-button",""],["a","mat-raised-button",""],["a","mat-flat-button",""],["a","mat-stroked-button",""]],hostAttrs:[1,"mdc-button"],inputs:{appearance:[0,"matButton","appearance"]},exportAs:["matButton","matAnchor"],features:[_e],ngContentSelectors:i,decls:8,vars:5,consts:[[1,"mat-mdc-button-persistent-ripple"],[1,"mdc-button__label"],[1,"mat-mdc-button-progress-indicator-container"],[1,"mat-focus-indicator"],[1,"mat-mdc-button-touch-target"]],template:function(a,s){a&1&&(Oe(t),vt(0,"span",0),U(1),xe(2,"span",1),U(3,1),Ce(),U(4,2),de(5,r,2,0,"div",2),vt(6,"span",3)(7,"span",4)),a&2&&(Z("mdc-button__ripple",!s._isFab)("mdc-fab__ripple",s._isFab),C(5),ue(s.showProgress()?5:-1))},styles:[`.mat-mdc-button-base {
  text-decoration: none;
}
.mat-mdc-button-base .mat-icon {
  min-height: fit-content;
  flex-shrink: 0;
}
@media (hover: none) {
  .mat-mdc-button-base:hover > span.mat-mdc-button-persistent-ripple::before {
    opacity: 0;
  }
}

.mdc-button {
  -webkit-user-select: none;
  user-select: none;
  position: relative;
  display: inline-flex;
  align-items: center;
  justify-content: center;
  box-sizing: border-box;
  min-width: 64px;
  border: none;
  outline: none;
  line-height: inherit;
  -webkit-appearance: none;
  overflow: visible;
  vertical-align: middle;
  background: transparent;
  padding: 0 8px;
}
.mdc-button::-moz-focus-inner {
  padding: 0;
  border: 0;
}
.mdc-button:active {
  outline: none;
}
.mdc-button:hover {
  cursor: pointer;
}
.mdc-button:disabled {
  cursor: default;
  pointer-events: none;
}
.mdc-button[hidden] {
  display: none;
}
.mdc-button .mdc-button__label {
  position: relative;
}

.mat-mdc-button {
  padding: 0 var(--%NS%mat-button-text-horizontal-padding, 12px);
  height: var(--%NS%mat-button-text-container-height, 40px);
  font-family: var(--%NS%mat-button-text-label-text-font, var(--%NS%mat-sys-label-large-font));
  font-size: var(--%NS%mat-button-text-label-text-size, var(--%NS%mat-sys-label-large-size));
  letter-spacing: var(--%NS%mat-button-text-label-text-tracking, var(--%NS%mat-sys-label-large-tracking));
  text-transform: var(--%NS%mat-button-text-label-text-transform);
  font-weight: var(--%NS%mat-button-text-label-text-weight, var(--%NS%mat-sys-label-large-weight));
}
.mat-mdc-button, .mat-mdc-button .mdc-button__ripple {
  border-radius: var(--%NS%mat-button-text-container-shape, var(--%NS%mat-sys-corner-full));
}
.mat-mdc-button:not(:disabled) {
  color: var(--%NS%mat-button-text-label-text-color, var(--%NS%mat-sys-primary));
}
.mat-mdc-button[disabled], .mat-mdc-button.mat-mdc-button-disabled {
  cursor: default;
  pointer-events: none;
  color: var(--%NS%mat-button-text-disabled-label-text-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}
.mat-mdc-button.mat-mdc-button-disabled-interactive {
  pointer-events: auto;
}
.mat-mdc-button:has(.material-icons, .material-symbols-outlined, .material-symbols-rounded,
.material-symbols-sharp, mat-icon, [matButtonIcon]) {
  padding: 0 var(--%NS%mat-button-text-with-icon-horizontal-padding, 16px);
}
.mat-mdc-button > .mat-icon {
  margin-right: var(--%NS%mat-button-text-icon-spacing, 8px);
  margin-left: var(--%NS%mat-button-text-icon-offset, -4px);
}
[dir=rtl] .mat-mdc-button > .mat-icon {
  margin-right: var(--%NS%mat-button-text-icon-offset, -4px);
  margin-left: var(--%NS%mat-button-text-icon-spacing, 8px);
}
.mat-mdc-button .mdc-button__label + .mat-icon {
  margin-right: var(--%NS%mat-button-text-icon-offset, -4px);
  margin-left: var(--%NS%mat-button-text-icon-spacing, 8px);
}
[dir=rtl] .mat-mdc-button .mdc-button__label + .mat-icon {
  margin-right: var(--%NS%mat-button-text-icon-spacing, 8px);
  margin-left: var(--%NS%mat-button-text-icon-offset, -4px);
}
.mat-mdc-button .mat-ripple-element {
  background-color: var(--%NS%mat-button-text-ripple-color, color-mix(in srgb, var(--%NS%mat-sys-primary) calc(var(--%NS%mat-sys-pressed-state-layer-opacity) * 100%), transparent));
}
.mat-mdc-button .mat-mdc-button-persistent-ripple::before {
  background-color: var(--%NS%mat-button-text-state-layer-color, var(--%NS%mat-sys-primary));
}
.mat-mdc-button.mat-mdc-button-disabled .mat-mdc-button-persistent-ripple::before {
  background-color: var(--%NS%mat-button-text-disabled-state-layer-color, var(--%NS%mat-sys-on-surface-variant));
}
.mat-mdc-button:hover > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-text-hover-state-layer-opacity, var(--%NS%mat-sys-hover-state-layer-opacity));
}
.mat-mdc-button.cdk-program-focused > .mat-mdc-button-persistent-ripple::before, .mat-mdc-button.cdk-keyboard-focused > .mat-mdc-button-persistent-ripple::before, .mat-mdc-button.mat-mdc-button-disabled-interactive:focus > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-text-focus-state-layer-opacity, var(--%NS%mat-sys-focus-state-layer-opacity));
}
.mat-mdc-button:active > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-text-pressed-state-layer-opacity, var(--%NS%mat-sys-pressed-state-layer-opacity));
}
.mat-mdc-button .mat-mdc-button-touch-target {
  position: absolute;
  top: 50%;
  height: var(--%NS%mat-button-text-touch-target-size, 48px);
  display: var(--%NS%mat-button-text-touch-target-display, block);
  left: 0;
  right: 0;
  transform: translateY(-50%);
}

.mat-mdc-unelevated-button {
  transition: box-shadow 280ms cubic-bezier(0.4, 0, 0.2, 1);
  height: var(--%NS%mat-button-filled-container-height, 40px);
  font-family: var(--%NS%mat-button-filled-label-text-font, var(--%NS%mat-sys-label-large-font));
  font-size: var(--%NS%mat-button-filled-label-text-size, var(--%NS%mat-sys-label-large-size));
  letter-spacing: var(--%NS%mat-button-filled-label-text-tracking, var(--%NS%mat-sys-label-large-tracking));
  text-transform: var(--%NS%mat-button-filled-label-text-transform);
  font-weight: var(--%NS%mat-button-filled-label-text-weight, var(--%NS%mat-sys-label-large-weight));
  padding: 0 var(--%NS%mat-button-filled-horizontal-padding, 24px);
}
.mat-mdc-unelevated-button > .mat-icon {
  margin-right: var(--%NS%mat-button-filled-icon-spacing, 8px);
  margin-left: var(--%NS%mat-button-filled-icon-offset, -8px);
}
[dir=rtl] .mat-mdc-unelevated-button > .mat-icon {
  margin-right: var(--%NS%mat-button-filled-icon-offset, -8px);
  margin-left: var(--%NS%mat-button-filled-icon-spacing, 8px);
}
.mat-mdc-unelevated-button .mdc-button__label + .mat-icon {
  margin-right: var(--%NS%mat-button-filled-icon-offset, -8px);
  margin-left: var(--%NS%mat-button-filled-icon-spacing, 8px);
}
[dir=rtl] .mat-mdc-unelevated-button .mdc-button__label + .mat-icon {
  margin-right: var(--%NS%mat-button-filled-icon-spacing, 8px);
  margin-left: var(--%NS%mat-button-filled-icon-offset, -8px);
}
.mat-mdc-unelevated-button .mat-ripple-element {
  background-color: var(--%NS%mat-button-filled-ripple-color, color-mix(in srgb, var(--%NS%mat-sys-on-primary) calc(var(--%NS%mat-sys-pressed-state-layer-opacity) * 100%), transparent));
}
.mat-mdc-unelevated-button .mat-mdc-button-persistent-ripple::before {
  background-color: var(--%NS%mat-button-filled-state-layer-color, var(--%NS%mat-sys-on-primary));
}
.mat-mdc-unelevated-button.mat-mdc-button-disabled .mat-mdc-button-persistent-ripple::before {
  background-color: var(--%NS%mat-button-filled-disabled-state-layer-color, var(--%NS%mat-sys-on-surface-variant));
}
.mat-mdc-unelevated-button:hover > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-filled-hover-state-layer-opacity, var(--%NS%mat-sys-hover-state-layer-opacity));
}
.mat-mdc-unelevated-button.cdk-program-focused > .mat-mdc-button-persistent-ripple::before, .mat-mdc-unelevated-button.cdk-keyboard-focused > .mat-mdc-button-persistent-ripple::before, .mat-mdc-unelevated-button.mat-mdc-button-disabled-interactive:focus > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-filled-focus-state-layer-opacity, var(--%NS%mat-sys-focus-state-layer-opacity));
}
.mat-mdc-unelevated-button:active > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-filled-pressed-state-layer-opacity, var(--%NS%mat-sys-pressed-state-layer-opacity));
}
.mat-mdc-unelevated-button .mat-mdc-button-touch-target {
  position: absolute;
  top: 50%;
  height: var(--%NS%mat-button-filled-touch-target-size, 48px);
  display: var(--%NS%mat-button-filled-touch-target-display, block);
  left: 0;
  right: 0;
  transform: translateY(-50%);
}
.mat-mdc-unelevated-button:not(:disabled) {
  color: var(--%NS%mat-button-filled-label-text-color, var(--%NS%mat-sys-on-primary));
  background-color: var(--%NS%mat-button-filled-container-color, var(--%NS%mat-sys-primary));
}
.mat-mdc-unelevated-button, .mat-mdc-unelevated-button .mdc-button__ripple {
  border-radius: var(--%NS%mat-button-filled-container-shape, var(--%NS%mat-sys-corner-full));
}
.mat-mdc-unelevated-button .mat-mdc-button-progress-indicator-container {
  --%NS%mat-progress-spinner-active-indicator-color: var(--%NS%mat-button-filled-progress-active-indicator-color, var(--%NS%mat-sys-on-primary));
}
.mat-mdc-unelevated-button[disabled], .mat-mdc-unelevated-button.mat-mdc-button-disabled {
  cursor: default;
  pointer-events: none;
  color: var(--%NS%mat-button-filled-disabled-label-text-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
  background-color: var(--%NS%mat-button-filled-disabled-container-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 12%, transparent));
}
.mat-mdc-unelevated-button.mat-mdc-button-disabled-interactive {
  pointer-events: auto;
}

.mat-mdc-raised-button {
  transition: box-shadow 280ms cubic-bezier(0.4, 0, 0.2, 1);
  box-shadow: var(--%NS%mat-button-protected-container-elevation-shadow, var(--%NS%mat-sys-level1));
  height: var(--%NS%mat-button-protected-container-height, 40px);
  font-family: var(--%NS%mat-button-protected-label-text-font, var(--%NS%mat-sys-label-large-font));
  font-size: var(--%NS%mat-button-protected-label-text-size, var(--%NS%mat-sys-label-large-size));
  letter-spacing: var(--%NS%mat-button-protected-label-text-tracking, var(--%NS%mat-sys-label-large-tracking));
  text-transform: var(--%NS%mat-button-protected-label-text-transform);
  font-weight: var(--%NS%mat-button-protected-label-text-weight, var(--%NS%mat-sys-label-large-weight));
  padding: 0 var(--%NS%mat-button-protected-horizontal-padding, 24px);
}
.mat-mdc-raised-button > .mat-icon {
  margin-right: var(--%NS%mat-button-protected-icon-spacing, 8px);
  margin-left: var(--%NS%mat-button-protected-icon-offset, -8px);
}
[dir=rtl] .mat-mdc-raised-button > .mat-icon {
  margin-right: var(--%NS%mat-button-protected-icon-offset, -8px);
  margin-left: var(--%NS%mat-button-protected-icon-spacing, 8px);
}
.mat-mdc-raised-button .mdc-button__label + .mat-icon {
  margin-right: var(--%NS%mat-button-protected-icon-offset, -8px);
  margin-left: var(--%NS%mat-button-protected-icon-spacing, 8px);
}
[dir=rtl] .mat-mdc-raised-button .mdc-button__label + .mat-icon {
  margin-right: var(--%NS%mat-button-protected-icon-spacing, 8px);
  margin-left: var(--%NS%mat-button-protected-icon-offset, -8px);
}
.mat-mdc-raised-button .mat-ripple-element {
  background-color: var(--%NS%mat-button-protected-ripple-color, color-mix(in srgb, var(--%NS%mat-sys-primary) calc(var(--%NS%mat-sys-pressed-state-layer-opacity) * 100%), transparent));
}
.mat-mdc-raised-button .mat-mdc-button-persistent-ripple::before {
  background-color: var(--%NS%mat-button-protected-state-layer-color, var(--%NS%mat-sys-primary));
}
.mat-mdc-raised-button.mat-mdc-button-disabled .mat-mdc-button-persistent-ripple::before {
  background-color: var(--%NS%mat-button-protected-disabled-state-layer-color, var(--%NS%mat-sys-on-surface-variant));
}
.mat-mdc-raised-button:hover > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-protected-hover-state-layer-opacity, var(--%NS%mat-sys-hover-state-layer-opacity));
}
.mat-mdc-raised-button.cdk-program-focused > .mat-mdc-button-persistent-ripple::before, .mat-mdc-raised-button.cdk-keyboard-focused > .mat-mdc-button-persistent-ripple::before, .mat-mdc-raised-button.mat-mdc-button-disabled-interactive:focus > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-protected-focus-state-layer-opacity, var(--%NS%mat-sys-focus-state-layer-opacity));
}
.mat-mdc-raised-button:active > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-protected-pressed-state-layer-opacity, var(--%NS%mat-sys-pressed-state-layer-opacity));
}
.mat-mdc-raised-button .mat-mdc-button-touch-target {
  position: absolute;
  top: 50%;
  height: var(--%NS%mat-button-protected-touch-target-size, 48px);
  display: var(--%NS%mat-button-protected-touch-target-display, block);
  left: 0;
  right: 0;
  transform: translateY(-50%);
}
.mat-mdc-raised-button:not(:disabled) {
  color: var(--%NS%mat-button-protected-label-text-color, var(--%NS%mat-sys-primary));
  background-color: var(--%NS%mat-button-protected-container-color, var(--%NS%mat-sys-surface));
}
.mat-mdc-raised-button, .mat-mdc-raised-button .mdc-button__ripple {
  border-radius: var(--%NS%mat-button-protected-container-shape, var(--%NS%mat-sys-corner-full));
}
@media (hover: hover) {
  .mat-mdc-raised-button:hover {
    box-shadow: var(--%NS%mat-button-protected-hover-container-elevation-shadow, var(--%NS%mat-sys-level2));
  }
}
.mat-mdc-raised-button:focus {
  box-shadow: var(--%NS%mat-button-protected-focus-container-elevation-shadow, var(--%NS%mat-sys-level1));
}
.mat-mdc-raised-button:active, .mat-mdc-raised-button:focus:active {
  box-shadow: var(--%NS%mat-button-protected-pressed-container-elevation-shadow, var(--%NS%mat-sys-level1));
}
.mat-mdc-raised-button[disabled], .mat-mdc-raised-button.mat-mdc-button-disabled {
  cursor: default;
  pointer-events: none;
  color: var(--%NS%mat-button-protected-disabled-label-text-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
  background-color: var(--%NS%mat-button-protected-disabled-container-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 12%, transparent));
}
.mat-mdc-raised-button[disabled].mat-mdc-button-disabled, .mat-mdc-raised-button.mat-mdc-button-disabled.mat-mdc-button-disabled {
  box-shadow: var(--%NS%mat-button-protected-disabled-container-elevation-shadow, var(--%NS%mat-sys-level0));
}
.mat-mdc-raised-button.mat-mdc-button-disabled-interactive {
  pointer-events: auto;
}

.mat-mdc-outlined-button {
  border-style: solid;
  transition: border 280ms cubic-bezier(0.4, 0, 0.2, 1);
  height: var(--%NS%mat-button-outlined-container-height, 40px);
  font-family: var(--%NS%mat-button-outlined-label-text-font, var(--%NS%mat-sys-label-large-font));
  font-size: var(--%NS%mat-button-outlined-label-text-size, var(--%NS%mat-sys-label-large-size));
  letter-spacing: var(--%NS%mat-button-outlined-label-text-tracking, var(--%NS%mat-sys-label-large-tracking));
  text-transform: var(--%NS%mat-button-outlined-label-text-transform);
  font-weight: var(--%NS%mat-button-outlined-label-text-weight, var(--%NS%mat-sys-label-large-weight));
  border-radius: var(--%NS%mat-button-outlined-container-shape, var(--%NS%mat-sys-corner-full));
  border-width: var(--%NS%mat-button-outlined-outline-width, 1px);
  padding: 0 var(--%NS%mat-button-outlined-horizontal-padding, 24px);
}
.mat-mdc-outlined-button > .mat-icon {
  margin-right: var(--%NS%mat-button-outlined-icon-spacing, 8px);
  margin-left: var(--%NS%mat-button-outlined-icon-offset, -8px);
}
[dir=rtl] .mat-mdc-outlined-button > .mat-icon {
  margin-right: var(--%NS%mat-button-outlined-icon-offset, -8px);
  margin-left: var(--%NS%mat-button-outlined-icon-spacing, 8px);
}
.mat-mdc-outlined-button .mdc-button__label + .mat-icon {
  margin-right: var(--%NS%mat-button-outlined-icon-offset, -8px);
  margin-left: var(--%NS%mat-button-outlined-icon-spacing, 8px);
}
[dir=rtl] .mat-mdc-outlined-button .mdc-button__label + .mat-icon {
  margin-right: var(--%NS%mat-button-outlined-icon-spacing, 8px);
  margin-left: var(--%NS%mat-button-outlined-icon-offset, -8px);
}
.mat-mdc-outlined-button .mat-ripple-element {
  background-color: var(--%NS%mat-button-outlined-ripple-color, color-mix(in srgb, var(--%NS%mat-sys-primary) calc(var(--%NS%mat-sys-pressed-state-layer-opacity) * 100%), transparent));
}
.mat-mdc-outlined-button .mat-mdc-button-persistent-ripple::before {
  background-color: var(--%NS%mat-button-outlined-state-layer-color, var(--%NS%mat-sys-primary));
}
.mat-mdc-outlined-button.mat-mdc-button-disabled .mat-mdc-button-persistent-ripple::before {
  background-color: var(--%NS%mat-button-outlined-disabled-state-layer-color, var(--%NS%mat-sys-on-surface-variant));
}
.mat-mdc-outlined-button:hover > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-outlined-hover-state-layer-opacity, var(--%NS%mat-sys-hover-state-layer-opacity));
}
.mat-mdc-outlined-button.cdk-program-focused > .mat-mdc-button-persistent-ripple::before, .mat-mdc-outlined-button.cdk-keyboard-focused > .mat-mdc-button-persistent-ripple::before, .mat-mdc-outlined-button.mat-mdc-button-disabled-interactive:focus > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-outlined-focus-state-layer-opacity, var(--%NS%mat-sys-focus-state-layer-opacity));
}
.mat-mdc-outlined-button:active > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-outlined-pressed-state-layer-opacity, var(--%NS%mat-sys-pressed-state-layer-opacity));
}
.mat-mdc-outlined-button .mat-mdc-button-touch-target {
  position: absolute;
  top: 50%;
  height: var(--%NS%mat-button-outlined-touch-target-size, 48px);
  display: var(--%NS%mat-button-outlined-touch-target-display, block);
  left: 0;
  right: 0;
  transform: translateY(-50%);
}
.mat-mdc-outlined-button:not(:disabled) {
  color: var(--%NS%mat-button-outlined-label-text-color, var(--%NS%mat-sys-primary));
  border-color: var(--%NS%mat-button-outlined-outline-color, var(--%NS%mat-sys-outline));
}
.mat-mdc-outlined-button[disabled], .mat-mdc-outlined-button.mat-mdc-button-disabled {
  cursor: default;
  pointer-events: none;
  color: var(--%NS%mat-button-outlined-disabled-label-text-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
  border-color: var(--%NS%mat-button-outlined-disabled-outline-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 12%, transparent));
}
.mat-mdc-outlined-button.mat-mdc-button-disabled-interactive {
  pointer-events: auto;
}

.mat-tonal-button {
  transition: box-shadow 280ms cubic-bezier(0.4, 0, 0.2, 1);
  height: var(--%NS%mat-button-tonal-container-height, 40px);
  font-family: var(--%NS%mat-button-tonal-label-text-font, var(--%NS%mat-sys-label-large-font));
  font-size: var(--%NS%mat-button-tonal-label-text-size, var(--%NS%mat-sys-label-large-size));
  letter-spacing: var(--%NS%mat-button-tonal-label-text-tracking, var(--%NS%mat-sys-label-large-tracking));
  text-transform: var(--%NS%mat-button-tonal-label-text-transform);
  font-weight: var(--%NS%mat-button-tonal-label-text-weight, var(--%NS%mat-sys-label-large-weight));
  padding: 0 var(--%NS%mat-button-tonal-horizontal-padding, 24px);
}
.mat-tonal-button:not(:disabled) {
  color: var(--%NS%mat-button-tonal-label-text-color, var(--%NS%mat-sys-on-secondary-container));
  background-color: var(--%NS%mat-button-tonal-container-color, var(--%NS%mat-sys-secondary-container));
}
.mat-tonal-button, .mat-tonal-button .mdc-button__ripple {
  border-radius: var(--%NS%mat-button-tonal-container-shape, var(--%NS%mat-sys-corner-full));
}
.mat-tonal-button[disabled], .mat-tonal-button.mat-mdc-button-disabled {
  cursor: default;
  pointer-events: none;
  color: var(--%NS%mat-button-tonal-disabled-label-text-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
  background-color: var(--%NS%mat-button-tonal-disabled-container-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 12%, transparent));
}
.mat-tonal-button.mat-mdc-button-disabled-interactive {
  pointer-events: auto;
}
.mat-tonal-button > .mat-icon {
  margin-right: var(--%NS%mat-button-tonal-icon-spacing, 8px);
  margin-left: var(--%NS%mat-button-tonal-icon-offset, -8px);
}
[dir=rtl] .mat-tonal-button > .mat-icon {
  margin-right: var(--%NS%mat-button-tonal-icon-offset, -8px);
  margin-left: var(--%NS%mat-button-tonal-icon-spacing, 8px);
}
.mat-tonal-button .mdc-button__label + .mat-icon {
  margin-right: var(--%NS%mat-button-tonal-icon-offset, -8px);
  margin-left: var(--%NS%mat-button-tonal-icon-spacing, 8px);
}
[dir=rtl] .mat-tonal-button .mdc-button__label + .mat-icon {
  margin-right: var(--%NS%mat-button-tonal-icon-spacing, 8px);
  margin-left: var(--%NS%mat-button-tonal-icon-offset, -8px);
}
.mat-tonal-button .mat-ripple-element {
  background-color: var(--%NS%mat-button-tonal-ripple-color, color-mix(in srgb, var(--%NS%mat-sys-on-secondary-container) calc(var(--%NS%mat-sys-pressed-state-layer-opacity) * 100%), transparent));
}
.mat-tonal-button .mat-mdc-button-persistent-ripple::before {
  background-color: var(--%NS%mat-button-tonal-state-layer-color, var(--%NS%mat-sys-on-secondary-container));
}
.mat-tonal-button.mat-mdc-button-disabled .mat-mdc-button-persistent-ripple::before {
  background-color: var(--%NS%mat-button-tonal-disabled-state-layer-color, var(--%NS%mat-sys-on-surface-variant));
}
.mat-tonal-button:hover > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-tonal-hover-state-layer-opacity, var(--%NS%mat-sys-hover-state-layer-opacity));
}
.mat-tonal-button.cdk-program-focused > .mat-mdc-button-persistent-ripple::before, .mat-tonal-button.cdk-keyboard-focused > .mat-mdc-button-persistent-ripple::before, .mat-tonal-button.mat-mdc-button-disabled-interactive:focus > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-tonal-focus-state-layer-opacity, var(--%NS%mat-sys-focus-state-layer-opacity));
}
.mat-tonal-button:active > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-button-tonal-pressed-state-layer-opacity, var(--%NS%mat-sys-pressed-state-layer-opacity));
}
.mat-tonal-button .mat-mdc-button-touch-target {
  position: absolute;
  top: 50%;
  height: var(--%NS%mat-button-tonal-touch-target-size, 48px);
  display: var(--%NS%mat-button-tonal-touch-target-display, block);
  left: 0;
  right: 0;
  transform: translateY(-50%);
}

.mat-mdc-button,
.mat-mdc-unelevated-button,
.mat-mdc-raised-button,
.mat-mdc-outlined-button,
.mat-tonal-button {
  -webkit-tap-highlight-color: transparent;
}
.mat-mdc-button .mat-mdc-button-ripple,
.mat-mdc-button .mat-mdc-button-persistent-ripple,
.mat-mdc-button .mat-mdc-button-persistent-ripple::before,
.mat-mdc-unelevated-button .mat-mdc-button-ripple,
.mat-mdc-unelevated-button .mat-mdc-button-persistent-ripple,
.mat-mdc-unelevated-button .mat-mdc-button-persistent-ripple::before,
.mat-mdc-raised-button .mat-mdc-button-ripple,
.mat-mdc-raised-button .mat-mdc-button-persistent-ripple,
.mat-mdc-raised-button .mat-mdc-button-persistent-ripple::before,
.mat-mdc-outlined-button .mat-mdc-button-ripple,
.mat-mdc-outlined-button .mat-mdc-button-persistent-ripple,
.mat-mdc-outlined-button .mat-mdc-button-persistent-ripple::before,
.mat-tonal-button .mat-mdc-button-ripple,
.mat-tonal-button .mat-mdc-button-persistent-ripple,
.mat-tonal-button .mat-mdc-button-persistent-ripple::before {
  top: 0;
  left: 0;
  right: 0;
  bottom: 0;
  position: absolute;
  pointer-events: none;
  border-radius: inherit;
}
.mat-mdc-button .mat-mdc-button-ripple,
.mat-mdc-unelevated-button .mat-mdc-button-ripple,
.mat-mdc-raised-button .mat-mdc-button-ripple,
.mat-mdc-outlined-button .mat-mdc-button-ripple,
.mat-tonal-button .mat-mdc-button-ripple {
  overflow: hidden;
}
.mat-mdc-button .mat-mdc-button-persistent-ripple::before,
.mat-mdc-unelevated-button .mat-mdc-button-persistent-ripple::before,
.mat-mdc-raised-button .mat-mdc-button-persistent-ripple::before,
.mat-mdc-outlined-button .mat-mdc-button-persistent-ripple::before,
.mat-tonal-button .mat-mdc-button-persistent-ripple::before {
  content: "";
  opacity: 0;
}
.mat-mdc-button .mdc-button__label,
.mat-mdc-button .mat-icon,
.mat-mdc-unelevated-button .mdc-button__label,
.mat-mdc-unelevated-button .mat-icon,
.mat-mdc-raised-button .mdc-button__label,
.mat-mdc-raised-button .mat-icon,
.mat-mdc-outlined-button .mdc-button__label,
.mat-mdc-outlined-button .mat-icon,
.mat-tonal-button .mdc-button__label,
.mat-tonal-button .mat-icon {
  z-index: 1;
  position: relative;
}
.mat-mdc-button .mat-focus-indicator,
.mat-mdc-unelevated-button .mat-focus-indicator,
.mat-mdc-raised-button .mat-focus-indicator,
.mat-mdc-outlined-button .mat-focus-indicator,
.mat-tonal-button .mat-focus-indicator {
  top: 0;
  left: 0;
  right: 0;
  bottom: 0;
  position: absolute;
  border-radius: inherit;
}
.mat-mdc-button:focus-visible > .mat-focus-indicator::before,
.mat-mdc-unelevated-button:focus-visible > .mat-focus-indicator::before,
.mat-mdc-raised-button:focus-visible > .mat-focus-indicator::before,
.mat-mdc-outlined-button:focus-visible > .mat-focus-indicator::before,
.mat-tonal-button:focus-visible > .mat-focus-indicator::before {
  content: "";
  border-radius: inherit;
}
.mat-mdc-button._mat-animation-noopable,
.mat-mdc-unelevated-button._mat-animation-noopable,
.mat-mdc-raised-button._mat-animation-noopable,
.mat-mdc-outlined-button._mat-animation-noopable,
.mat-tonal-button._mat-animation-noopable {
  transition: none !important;
  animation: none !important;
}
.mat-mdc-button > .mat-icon,
.mat-mdc-unelevated-button > .mat-icon,
.mat-mdc-raised-button > .mat-icon,
.mat-mdc-outlined-button > .mat-icon,
.mat-tonal-button > .mat-icon {
  display: inline-block;
  position: relative;
  vertical-align: top;
  font-size: 1.125rem;
  height: 1.125rem;
  width: 1.125rem;
}

.mat-mdc-outlined-button .mat-mdc-button-ripple,
.mat-mdc-outlined-button .mdc-button__ripple {
  top: -1px;
  left: -1px;
  bottom: -1px;
  right: -1px;
}

.mat-mdc-unelevated-button .mat-focus-indicator::before,
.mat-tonal-button .mat-focus-indicator::before,
.mat-mdc-raised-button .mat-focus-indicator::before {
  margin: calc(calc(var(--%NS%mat-focus-indicator-border-width, 3px) + 2px) * -1);
}

.mat-mdc-outlined-button .mat-focus-indicator::before {
  margin: calc(calc(var(--%NS%mat-focus-indicator-border-width, 3px) + 3px) * -1);
}

.mat-mdc-button-progress-indicator-container {
  position: absolute;
  inset-inline-start: 0;
  inset-block-start: 0;
  display: flex;
  align-items: center;
  justify-content: center;
  width: 100%;
  height: 100%;
  box-sizing: border-box;
}

.mat-mdc-button-progress-indicator-shown mat-icon,
.mat-mdc-button-progress-indicator-shown [matButtonIcon],
.mat-mdc-button-progress-indicator-shown .mdc-button__label {
  visibility: hidden;
}
`,`@media (forced-colors: active) {
  .mat-mdc-button:not(.mdc-button--outlined),
  .mat-mdc-unelevated-button:not(.mdc-button--outlined),
  .mat-mdc-raised-button:not(.mdc-button--outlined),
  .mat-mdc-outlined-button:not(.mdc-button--outlined),
  .mat-mdc-button-base.mat-tonal-button,
  .mat-mdc-icon-button.mat-mdc-icon-button,
  .mat-mdc-outlined-button .mdc-button__ripple {
    outline: solid 1px;
  }
}
`],encapsulation:2})})()}return e})();function wR(e){return e.hasAttribute("mat-raised-button")?"elevated":e.hasAttribute("mat-stroked-button")?"outlined":e.hasAttribute("mat-flat-button")?"filled":e.hasAttribute("mat-button")?"text":null}var SR=new _("mat-mdc-fab-default-options",{providedIn:"root",factory:()=>og}),og={color:"accent"};var C0=(()=>{class e extends Kd{_options=u(SR,{optional:!0});_isFab=!0;constructor(){super(),this._options=this._options||og,this.color=this._options.color||og.color}static \u0275fac=function(i){return new(i||e)};static \u0275cmp=(function(){let t=[[["",8,"material-icons",3,"iconPositionEnd",""],["mat-icon",3,"iconPositionEnd",""],["","matButtonIcon","",3,"iconPositionEnd",""],["",8,"material-symbols-outlined",3,"iconPositionEnd",""],["",8,"material-symbols-rounded",3,"iconPositionEnd",""],["",8,"material-symbols-sharp",3,"iconPositionEnd",""]],"*",[["","iconPositionEnd","",8,"material-icons"],["mat-icon","iconPositionEnd",""],["","matButtonIcon","","iconPositionEnd",""],["","iconPositionEnd","",8,"material-symbols-outlined"],["","iconPositionEnd","",8,"material-symbols-rounded"],["","iconPositionEnd","",8,"material-symbols-sharp"]],[["","progressIndicator",""]]],i=[".material-icons:not([iconPositionEnd]), mat-icon:not([iconPositionEnd]), [matButtonIcon]:not([iconPositionEnd]), .material-symbols-outlined:not([iconPositionEnd]), .material-symbols-rounded:not([iconPositionEnd]), .material-symbols-sharp:not([iconPositionEnd])","*",".material-icons[iconPositionEnd], mat-icon[iconPositionEnd], [matButtonIcon][iconPositionEnd], .material-symbols-outlined[iconPositionEnd], .material-symbols-rounded[iconPositionEnd], .material-symbols-sharp[iconPositionEnd]","[progressIndicator]"];function r(o,a){o&1&&(xe(0,"div",2),U(1,3),Ce())}return j({type:e,selectors:[["button","mat-mini-fab",""],["a","mat-mini-fab",""],["button","matMiniFab",""],["a","matMiniFab",""]],hostAttrs:[1,"mdc-fab","mat-mdc-fab-base","mdc-fab--mini","mat-mdc-mini-fab"],exportAs:["matButton","matAnchor"],features:[_e],ngContentSelectors:i,decls:8,vars:5,consts:[[1,"mat-mdc-button-persistent-ripple"],[1,"mdc-button__label"],[1,"mat-mdc-button-progress-indicator-container"],[1,"mat-focus-indicator"],[1,"mat-mdc-button-touch-target"]],template:function(a,s){a&1&&(Oe(t),vt(0,"span",0),U(1),xe(2,"span",1),U(3,1),Ce(),U(4,2),de(5,r,2,0,"div",2),vt(6,"span",3)(7,"span",4)),a&2&&(Z("mdc-button__ripple",!s._isFab)("mdc-fab__ripple",s._isFab),C(5),ue(s.showProgress()?5:-1))},styles:[`.mat-mdc-fab-base {
  -webkit-user-select: none;
  user-select: none;
  position: relative;
  display: inline-flex;
  align-items: center;
  justify-content: center;
  box-sizing: border-box;
  width: 56px;
  height: 56px;
  padding: 0;
  border: none;
  fill: currentColor;
  text-decoration: none;
  cursor: pointer;
  -moz-appearance: none;
  -webkit-appearance: none;
  overflow: visible;
  transition: box-shadow 280ms cubic-bezier(0.4, 0, 0.2, 1), opacity 15ms linear 30ms, transform 270ms 0ms cubic-bezier(0, 0, 0.2, 1);
  flex-shrink: 0;
  -webkit-tap-highlight-color: transparent;
}
.mat-mdc-fab-base .mat-mdc-button-ripple,
.mat-mdc-fab-base .mat-mdc-button-persistent-ripple,
.mat-mdc-fab-base .mat-mdc-button-persistent-ripple::before {
  top: 0;
  left: 0;
  right: 0;
  bottom: 0;
  position: absolute;
  pointer-events: none;
  border-radius: inherit;
}
.mat-mdc-fab-base .mat-mdc-button-ripple {
  overflow: hidden;
}
.mat-mdc-fab-base .mat-mdc-button-persistent-ripple::before {
  content: "";
  opacity: 0;
}
.mat-mdc-fab-base .mdc-button__label,
.mat-mdc-fab-base .mat-icon {
  z-index: 1;
  position: relative;
}
.mat-mdc-fab-base .mat-focus-indicator {
  top: 0;
  left: 0;
  right: 0;
  bottom: 0;
  position: absolute;
}
.mat-mdc-fab-base:focus-visible > .mat-focus-indicator::before {
  content: "";
}
.mat-mdc-fab-base._mat-animation-noopable {
  transition: none !important;
  animation: none !important;
}
.mat-mdc-fab-base::before {
  position: absolute;
  box-sizing: border-box;
  width: 100%;
  height: 100%;
  top: 0;
  left: 0;
  border: 1px solid transparent;
  border-radius: inherit;
  content: "";
  pointer-events: none;
}
.mat-mdc-fab-base[hidden] {
  display: none;
}
.mat-mdc-fab-base::-moz-focus-inner {
  padding: 0;
  border: 0;
}
.mat-mdc-fab-base:active, .mat-mdc-fab-base:focus {
  outline: none;
}
.mat-mdc-fab-base:hover {
  cursor: pointer;
}
.mat-mdc-fab-base > svg {
  width: 100%;
}
.mat-mdc-fab-base .mat-icon,
.mat-mdc-fab-base .material-icons,
.mat-mdc-fab-base .material-symbols-outlined,
.mat-mdc-fab-base .material-symbols-rounded,
.mat-mdc-fab-base .material-symbols-sharp {
  transition: transform 180ms 90ms cubic-bezier(0, 0, 0.2, 1);
  fill: currentColor;
  will-change: transform;
}
.mat-mdc-fab-base .mat-focus-indicator::before {
  margin: calc(calc(var(--%NS%mat-focus-indicator-border-width, 3px) + 2px) * -1);
  border-radius: calc(var(--%NS%mat-fab-container-shape, var(--%NS%mat-sys-corner-large)) + calc(var(--%NS%mat-focus-indicator-border-width, 3px) + 2px));
}
.mat-mdc-fab-base[disabled], .mat-mdc-fab-base.mat-mdc-button-disabled {
  cursor: default;
  pointer-events: none;
}
.mat-mdc-fab-base[disabled], .mat-mdc-fab-base[disabled]:focus, .mat-mdc-fab-base.mat-mdc-button-disabled, .mat-mdc-fab-base.mat-mdc-button-disabled:focus {
  box-shadow: none;
}
.mat-mdc-fab-base.mat-mdc-button-disabled-interactive {
  pointer-events: auto;
}

.mat-mdc-fab {
  background-color: var(--%NS%mat-fab-container-color, var(--%NS%mat-sys-primary-container));
  border-radius: var(--%NS%mat-fab-container-shape, var(--%NS%mat-sys-corner-large));
  color: var(--%NS%mat-fab-foreground-color, var(--%NS%mat-sys-on-primary-container, inherit));
  box-shadow: var(--%NS%mat-fab-container-elevation-shadow, var(--%NS%mat-sys-level3));
}
@media (hover: hover) {
  .mat-mdc-fab:hover {
    box-shadow: var(--%NS%mat-fab-hover-container-elevation-shadow, var(--%NS%mat-sys-level4));
  }
}
.mat-mdc-fab:focus {
  box-shadow: var(--%NS%mat-fab-focus-container-elevation-shadow, var(--%NS%mat-sys-level3));
}
.mat-mdc-fab:active, .mat-mdc-fab:focus:active {
  box-shadow: var(--%NS%mat-fab-pressed-container-elevation-shadow, var(--%NS%mat-sys-level3));
}
.mat-mdc-fab[disabled], .mat-mdc-fab.mat-mdc-button-disabled {
  cursor: default;
  pointer-events: none;
  color: var(--%NS%mat-fab-disabled-state-foreground-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
  background-color: var(--%NS%mat-fab-disabled-state-container-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 12%, transparent));
}
.mat-mdc-fab.mat-mdc-button-disabled-interactive {
  pointer-events: auto;
}
.mat-mdc-fab .mat-mdc-button-touch-target {
  position: absolute;
  top: 50%;
  height: var(--%NS%mat-fab-touch-target-size, 48px);
  display: var(--%NS%mat-fab-touch-target-display, block);
  left: 50%;
  width: var(--%NS%mat-fab-touch-target-size, 48px);
  transform: translate(-50%, -50%);
}
.mat-mdc-fab .mat-ripple-element {
  background-color: var(--%NS%mat-fab-ripple-color, color-mix(in srgb, var(--%NS%mat-sys-on-primary-container) calc(var(--%NS%mat-sys-pressed-state-layer-opacity) * 100%), transparent));
}
.mat-mdc-fab .mat-mdc-button-persistent-ripple::before {
  background-color: var(--%NS%mat-fab-state-layer-color, var(--%NS%mat-sys-on-primary-container));
}
.mat-mdc-fab.mat-mdc-button-disabled .mat-mdc-button-persistent-ripple::before {
  background-color: var(--%NS%mat-fab-disabled-state-layer-color);
}
.mat-mdc-fab:hover > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-fab-hover-state-layer-opacity, var(--%NS%mat-sys-hover-state-layer-opacity));
}
.mat-mdc-fab.cdk-program-focused > .mat-mdc-button-persistent-ripple::before, .mat-mdc-fab.cdk-keyboard-focused > .mat-mdc-button-persistent-ripple::before, .mat-mdc-fab.mat-mdc-button-disabled-interactive:focus > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-fab-focus-state-layer-opacity, var(--%NS%mat-sys-focus-state-layer-opacity));
}
.mat-mdc-fab:active > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-fab-pressed-state-layer-opacity, var(--%NS%mat-sys-pressed-state-layer-opacity));
}

.mat-mdc-mini-fab {
  width: 40px;
  height: 40px;
  background-color: var(--%NS%mat-fab-small-container-color, var(--%NS%mat-sys-primary-container));
  border-radius: var(--%NS%mat-fab-small-container-shape, var(--%NS%mat-sys-corner-medium));
  color: var(--%NS%mat-fab-small-foreground-color, var(--%NS%mat-sys-on-primary-container, inherit));
  box-shadow: var(--%NS%mat-fab-small-container-elevation-shadow, var(--%NS%mat-sys-level3));
}
@media (hover: hover) {
  .mat-mdc-mini-fab:hover {
    box-shadow: var(--%NS%mat-fab-small-hover-container-elevation-shadow, var(--%NS%mat-sys-level4));
  }
}
.mat-mdc-mini-fab:focus {
  box-shadow: var(--%NS%mat-fab-small-focus-container-elevation-shadow, var(--%NS%mat-sys-level3));
}
.mat-mdc-mini-fab:active, .mat-mdc-mini-fab:focus:active {
  box-shadow: var(--%NS%mat-fab-small-pressed-container-elevation-shadow, var(--%NS%mat-sys-level3));
}
.mat-mdc-mini-fab .mat-focus-indicator::before {
  border-radius: calc(var(--%NS%mat-fab-small-container-shape, var(--%NS%mat-sys-corner-medium)) + calc(var(--%NS%mat-focus-indicator-border-width, 3px) + 2px));
}
.mat-mdc-mini-fab[disabled], .mat-mdc-mini-fab.mat-mdc-button-disabled {
  cursor: default;
  pointer-events: none;
  color: var(--%NS%mat-fab-small-disabled-state-foreground-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
  background-color: var(--%NS%mat-fab-small-disabled-state-container-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 12%, transparent));
}
.mat-mdc-mini-fab.mat-mdc-button-disabled-interactive {
  pointer-events: auto;
}
.mat-mdc-mini-fab .mat-mdc-button-touch-target {
  position: absolute;
  top: 50%;
  height: var(--%NS%mat-fab-small-touch-target-size, 48px);
  display: var(--%NS%mat-fab-small-touch-target-display);
  left: 50%;
  width: var(--%NS%mat-fab-small-touch-target-size, 48px);
  transform: translate(-50%, -50%);
}
.mat-mdc-mini-fab .mat-ripple-element {
  background-color: var(--%NS%mat-fab-small-ripple-color, color-mix(in srgb, var(--%NS%mat-sys-on-primary-container) calc(var(--%NS%mat-sys-pressed-state-layer-opacity) * 100%), transparent));
}
.mat-mdc-mini-fab .mat-mdc-button-persistent-ripple::before {
  background-color: var(--%NS%mat-fab-small-state-layer-color, var(--%NS%mat-sys-on-primary-container));
}
.mat-mdc-mini-fab.mat-mdc-button-disabled .mat-mdc-button-persistent-ripple::before {
  background-color: var(--%NS%mat-fab-small-disabled-state-layer-color);
}
.mat-mdc-mini-fab:hover > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-fab-small-hover-state-layer-opacity, var(--%NS%mat-sys-hover-state-layer-opacity));
}
.mat-mdc-mini-fab.cdk-program-focused > .mat-mdc-button-persistent-ripple::before, .mat-mdc-mini-fab.cdk-keyboard-focused > .mat-mdc-button-persistent-ripple::before, .mat-mdc-mini-fab.mat-mdc-button-disabled-interactive:focus > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-fab-small-focus-state-layer-opacity, var(--%NS%mat-sys-focus-state-layer-opacity));
}
.mat-mdc-mini-fab:active > .mat-mdc-button-persistent-ripple::before {
  opacity: var(--%NS%mat-fab-small-pressed-state-layer-opacity, var(--%NS%mat-sys-pressed-state-layer-opacity));
}

.mat-mdc-extended-fab {
  -moz-osx-font-smoothing: grayscale;
  -webkit-font-smoothing: antialiased;
  padding-left: 20px;
  padding-right: 20px;
  width: auto;
  max-width: 100%;
  line-height: normal;
  box-shadow: var(--%NS%mat-fab-extended-container-elevation-shadow, var(--%NS%mat-sys-level3));
  height: var(--%NS%mat-fab-extended-container-height, 56px);
  border-radius: var(--%NS%mat-fab-extended-container-shape, var(--%NS%mat-sys-corner-large));
  font-family: var(--%NS%mat-fab-extended-label-text-font, var(--%NS%mat-sys-label-large-font));
  font-size: var(--%NS%mat-fab-extended-label-text-size, var(--%NS%mat-sys-label-large-size));
  font-weight: var(--%NS%mat-fab-extended-label-text-weight, var(--%NS%mat-sys-label-large-weight));
  letter-spacing: var(--%NS%mat-fab-extended-label-text-tracking, var(--%NS%mat-sys-label-large-tracking));
}
@media (hover: hover) {
  .mat-mdc-extended-fab:hover {
    box-shadow: var(--%NS%mat-fab-extended-hover-container-elevation-shadow, var(--%NS%mat-sys-level4));
  }
}
.mat-mdc-extended-fab:focus {
  box-shadow: var(--%NS%mat-fab-extended-focus-container-elevation-shadow, var(--%NS%mat-sys-level3));
}
.mat-mdc-extended-fab:active, .mat-mdc-extended-fab:focus:active {
  box-shadow: var(--%NS%mat-fab-extended-pressed-container-elevation-shadow, var(--%NS%mat-sys-level3));
}
.mat-mdc-extended-fab[disabled], .mat-mdc-extended-fab.mat-mdc-button-disabled {
  cursor: default;
  pointer-events: none;
}
.mat-mdc-extended-fab[disabled], .mat-mdc-extended-fab[disabled]:focus, .mat-mdc-extended-fab.mat-mdc-button-disabled, .mat-mdc-extended-fab.mat-mdc-button-disabled:focus {
  box-shadow: none;
}
.mat-mdc-extended-fab.mat-mdc-button-disabled-interactive {
  pointer-events: auto;
}
[dir=rtl] .mat-mdc-extended-fab .mdc-button__label + .mat-icon, [dir=rtl] .mat-mdc-extended-fab .mdc-button__label + .material-icons, [dir=rtl] .mat-mdc-extended-fab .mdc-button__label + .material-symbols-outlined, [dir=rtl] .mat-mdc-extended-fab .mdc-button__label + .material-symbols-rounded, [dir=rtl] .mat-mdc-extended-fab .mdc-button__label + .material-symbols-sharp,
.mat-mdc-extended-fab > .mat-icon,
.mat-mdc-extended-fab > .material-icons,
.mat-mdc-extended-fab > .material-symbols-outlined,
.mat-mdc-extended-fab > .material-symbols-rounded,
.mat-mdc-extended-fab > .material-symbols-sharp {
  margin-left: -8px;
  margin-right: 12px;
}
.mat-mdc-extended-fab .mdc-button__label + .mat-icon,
.mat-mdc-extended-fab .mdc-button__label + .material-icons,
.mat-mdc-extended-fab .mdc-button__label + .material-symbols-outlined,
.mat-mdc-extended-fab .mdc-button__label + .material-symbols-rounded,
.mat-mdc-extended-fab .mdc-button__label + .material-symbols-sharp, [dir=rtl] .mat-mdc-extended-fab > .mat-icon, [dir=rtl] .mat-mdc-extended-fab > .material-icons, [dir=rtl] .mat-mdc-extended-fab > .material-symbols-outlined, [dir=rtl] .mat-mdc-extended-fab > .material-symbols-rounded, [dir=rtl] .mat-mdc-extended-fab > .material-symbols-sharp {
  margin-left: 12px;
  margin-right: -8px;
}
.mat-mdc-extended-fab .mat-mdc-button-touch-target {
  width: 100%;
}

.mat-mdc-button-progress-indicator-container {
  position: absolute;
  inset-inline-start: 0;
  margin-block-start: 0;
  display: flex;
  align-items: center;
  justify-content: center;
  width: 100%;
  height: 100%;
  box-sizing: border-box;
}

.mat-mdc-button-progress-indicator-shown mat-icon,
.mat-mdc-button-progress-indicator-shown [matButtonIcon],
.mat-mdc-button-progress-indicator-shown .mdc-button__label {
  visibility: hidden;
}
`],encapsulation:2})})()}return e})();var $i=(()=>{class e{static \u0275fac=function(i){return new(i||e)};static \u0275mod=ge({type:e});static \u0275inj=fe({imports:[ct]})}return e})();var E0=()=>["/"],CR=()=>["/search"],ER=()=>["/about"],Zd=class e{static \u0275fac=function(t){return new(t||e)};static \u0275cmp=j({type:e,selectors:[["app-navigation"]],decls:10,vars:8,consts:[[1,"nav-bar"],[3,"routerLink"],[1,"spacer"],["mat-button","",3,"routerLink"]],template:function(t,i){t&1&&(b(0,"mat-toolbar",0)(1,"a",1),x(2," BoRAT "),y(),He(3,"span",2),b(4,"a",3),x(5,"Home"),y(),b(6,"a",3),x(7,"Allocations"),y(),b(8,"a",3),x(9,"About"),y()()),t&2&&(C(),K("routerLink",jn(4,E0)),C(3),K("routerLink",jn(5,E0)),C(2),K("routerLink",jn(6,CR)),C(2),K("routerLink",jn(7,ER)))},dependencies:[Vd,jd,$i,En,Hn],styles:[".nav-bar[_ngcontent-%COMP%]{--%NS%mat-toolbar-container-background-color: var(--%NS%mat-sys-primary-container);--%NS%mat-toolbar-container-text-color: var(--%NS%mat-sys-primary)}mat-toolbar[_ngcontent-%COMP%]{display:flex;flex-wrap:wrap;align-items:center}.spacer[_ngcontent-%COMP%]{flex:1 1 auto}a[_ngcontent-%COMP%]{text-decoration:none;color:#000}"]})};var DR=()=>["/"],Qd=class e{title=A("Borat");static \u0275fac=function(t){return new(t||e)};static \u0275cmp=j({type:e,selectors:[["app-root"]],decls:8,vars:2,consts:[[3,"routerLink"],[1,"brand-name"],["src","./favicon.ico","alt","logo","aria-hidden","true",1,"brand-logo"],[1,"content"]],template:function(t,i){t&1&&(He(0,"app-navigation"),b(1,"main")(2,"a",0)(3,"header",1),He(4,"img",2),y()(),b(5,"section",3),He(6,"router-outlet"),y()(),He(7,"app-borat-footer")),t&2&&(C(2),K("routerLink",jn(1,DR)))},dependencies:[Ds,Hn,Bd,Zd],styles:["app-navigation[_ngcontent-%COMP%]{position:fixed;left:0;top:0;right:0;z-index:2}app-borat-footer[_ngcontent-%COMP%]{position:fixed;left:0;right:0;bottom:0;z-index:2}.content[_ngcontent-%COMP%]{padding:56px 15px}"],changeDetection:1})};var IR=(()=>{class e{static \u0275fac=function(i){return new(i||e)};static \u0275cmp=j({type:e,selectors:[["ng-component"]],hostAttrs:["cdk-text-field-style-loader",""],decls:0,vars:0,template:function(i,r){},styles:[`textarea.cdk-textarea-autosize {
  resize: none;
}

textarea.cdk-textarea-autosize-measuring {
  padding: 2px 0 !important;
  box-sizing: content-box !important;
  height: auto !important;
  overflow: hidden !important;
}

textarea.cdk-textarea-autosize-measuring-firefox {
  padding: 2px 0 !important;
  box-sizing: content-box !important;
  height: 0 !important;
}

@keyframes cdk-text-field-autofill-start { /*!*/ }
@keyframes cdk-text-field-autofill-end { /*!*/ }
.cdk-text-field-autofill-monitored:-webkit-autofill {
  animation: cdk-text-field-autofill-start 0s 1ms;
}

.cdk-text-field-autofill-monitored:not(:-webkit-autofill) {
  animation: cdk-text-field-autofill-end 0s 1ms;
}
`],encapsulation:2})}return e})(),MR={passive:!0},D0=(()=>{class e{_platform=u(Ye);_ngZone=u(q);_renderer=u(qt).createRenderer(null,null);_styleLoader=u(Xt);_monitoredElements=new Map;monitor(t){if(!this._platform.isBrowser)return ze;this._styleLoader.load(IR);let i=Qt(t),r=this._monitoredElements.get(i);if(r)return r.subject;let o=new k,a="cdk-text-field-autofilled",s=c=>{c.animationName==="cdk-text-field-autofill-start"&&!i.classList.contains(a)?(i.classList.add(a),this._ngZone.run(()=>o.next({target:c.target,isAutofilled:!0}))):c.animationName==="cdk-text-field-autofill-end"&&i.classList.contains(a)&&(i.classList.remove(a),this._ngZone.run(()=>o.next({target:c.target,isAutofilled:!1})))},l=this._ngZone.runOutsideAngular(()=>(i.classList.add("cdk-text-field-autofill-monitored"),this._renderer.listen(i,"animationstart",s,MR)));return this._monitoredElements.set(i,{subject:o,unlisten:l}),o}stopMonitoring(t){let i=Qt(t),r=this._monitoredElements.get(i);r&&(r.unlisten(),r.subject.complete(),i.classList.remove("cdk-text-field-autofill-monitored"),i.classList.remove("cdk-text-field-autofilled"),this._monitoredElements.delete(i))}ngOnDestroy(){this._monitoredElements.forEach((t,i)=>this.stopMonitoring(i))}static \u0275fac=function(i){return new(i||e)};static \u0275prov=T({token:e,factory:e.\u0275fac})}return e})();var I0=(()=>{class e{static \u0275fac=function(i){return new(i||e)};static \u0275mod=ge({type:e});static \u0275inj=fe({})}return e})();var F0=(()=>{class e{_renderer;_elementRef;onChange=t=>{};onTouched=()=>{};constructor(t,i){this._renderer=t,this._elementRef=i}setProperty(t,i){this._renderer.setProperty(this._elementRef.nativeElement,t,i)}registerOnTouched(t){this.onTouched=t}registerOnChange(t){this.onChange=t}setDisabledState(t){this.setProperty("disabled",t)}static \u0275fac=function(i){return new(i||e)(he(Ue),he(W))};static \u0275dir=M({type:e})}return e})(),NR=(()=>{class e extends F0{static \u0275fac=(()=>{let t;return function(r){return(t||(t=et(e)))(r||e)}})();static \u0275dir=M({type:e,features:[_e]})}return e})(),P0=new _("");var TR={provide:P0,useExisting:en(()=>su),multi:!0};function kR(){let e=dn()?dn().getUserAgent():"";return/android (\d+)/.test(e.toLowerCase())}var AR=new _(""),su=(()=>{class e extends F0{_compositionMode;_composing=!1;constructor(t,i,r){super(t,i),this._compositionMode=r,this._compositionMode==null&&(this._compositionMode=!kR())}writeValue(t){let i=t??"";this.setProperty("value",i)}_handleInput(t){(!this._compositionMode||this._compositionMode&&!this._composing)&&this.onChange(t)}_compositionStart(){this._composing=!0}_compositionEnd(t){this._composing=!1,this._compositionMode&&this.onChange(t)}static \u0275fac=function(i){return new(i||e)(he(Ue),he(W),he(AR,8))};static \u0275dir=M({type:e,selectors:[["input","formControlName","",3,"type","checkbox",3,"ngNoCva",""],["textarea","formControlName","",3,"ngNoCva",""],["input","formControl","",3,"type","checkbox",3,"ngNoCva",""],["textarea","formControl","",3,"ngNoCva",""],["input","ngModel","",3,"type","checkbox",3,"ngNoCva",""],["textarea","ngModel","",3,"ngNoCva",""],["","ngDefaultControl",""]],hostBindings:function(i,r){i&1&&be("input",function(a){return r._handleInput(a.target.value)})("blur",function(){return r.onTouched()})("compositionstart",function(){return r._compositionStart()})("compositionend",function(a){return r._compositionEnd(a.target.value)})},standalone:!1,features:[je([TR]),_e]})}return e})();function dg(e){return e==null||ug(e)===0}function ug(e){return e==null?null:Array.isArray(e)||typeof e=="string"?e.length:e instanceof Set?e.size:null}var lu=new _(""),mg=new _(""),RR=/^(?=.{1,254}$)(?=.{1,64}@)[a-zA-Z0-9!#$%&'*+/=?^_`{|}~-]+(?:\.[a-zA-Z0-9!#$%&'*+/=?^_`{|}~-]+)*@[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?(?:\.[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?)*$/,Us=class{static min(n){return OR(n)}static max(n){return FR(n)}static required(n){return L0(n)}static requiredTrue(n){return PR(n)}static email(n){return LR(n)}static minLength(n){return jR(n)}static maxLength(n){return VR(n)}static pattern(n){return BR(n)}static nullValidator(n){return Jd()}static compose(n){return H0(n)}static composeAsync(n){return $0(n)}};function OR(e){return n=>{if(n.value==null||e==null)return null;let t=parseFloat(n.value);return!isNaN(t)&&t<e?{min:{min:e,actual:n.value}}:null}}function FR(e){return n=>{if(n.value==null||e==null)return null;let t=parseFloat(n.value);return!isNaN(t)&&t>e?{max:{max:e,actual:n.value}}:null}}function L0(e){return dg(e.value)?{required:!0}:null}function PR(e){return e.value===!0?null:{required:!0}}function LR(e){return dg(e.value)||RR.test(e.value)?null:{email:!0}}function jR(e){return n=>{let t=n.value?.length??ug(n.value);return t===null||t===0?null:t<e?{minlength:{requiredLength:e,actualLength:t}}:null}}function VR(e){return n=>{let t=n.value?.length??ug(n.value);return t!==null&&t>e?{maxlength:{requiredLength:e,actualLength:t}}:null}}function BR(e){if(!e)return Jd;let n,t;return typeof e=="string"?(t="",e.charAt(0)!=="^"&&(t+="^"),t+=e,e.charAt(e.length-1)!=="$"&&(t+="$"),n=new RegExp(t)):(t=e.toString(),n=e),i=>{if(dg(i.value))return null;let r=i.value;return n.test(r)?null:{pattern:{requiredPattern:t,actualValue:r}}}}function Jd(e){return null}function j0(e){return e!=null}function V0(e){return On(e)?Ve(e):e}function B0(e){let n={};return e.forEach(t=>{n=t!=null?v(v({},n),t):n}),Object.keys(n).length===0?null:n}function z0(e,n){return n.map(t=>t(e))}function zR(e){return!e.validate}function U0(e){return e.map(n=>zR(n)?n:t=>n.validate(t))}function H0(e){if(!e)return null;let n=e.filter(j0);return n.length==0?null:function(t){return B0(z0(t,n))}}function fg(e){return e!=null?H0(U0(e)):null}function $0(e){if(!e)return null;let n=e.filter(j0);return n.length==0?null:function(t){let i=z0(t,n).map(V0);return ua(i).pipe(z(B0))}}function pg(e){return e!=null?$0(U0(e)):null}function M0(e,n){return e===null?[n]:Array.isArray(e)?[...e,n]:[e,n]}function G0(e){return e._rawValidators}function q0(e){return e._rawAsyncValidators}function ag(e){return e?Array.isArray(e)?e:[e]:[]}function eu(e,n){return Array.isArray(e)?e.includes(n):e===n}function N0(e,n){let t=ag(n);return ag(e).forEach(r=>{eu(t,r)||t.push(r)}),t}function T0(e,n){return ag(n).filter(t=>!eu(e,t))}var tu=class{get value(){return this.control?this.control.value:null}get valid(){return this.control?this.control.valid:null}get invalid(){return this.control?this.control.invalid:null}get pending(){return this.control?this.control.pending:null}get disabled(){return this.control?this.control.disabled:null}get enabled(){return this.control?this.control.enabled:null}get errors(){return this.control?this.control.errors:null}get pristine(){return this.control?this.control.pristine:null}get dirty(){return this.control?this.control.dirty:null}get touched(){return this.control?this.control.touched:null}get status(){return this.control?this.control.status:null}get untouched(){return this.control?this.control.untouched:null}get statusChanges(){return this.control?this.control.statusChanges:null}get valueChanges(){return this.control?this.control.valueChanges:null}get path(){return null}_composedValidatorFn;_composedAsyncValidatorFn;_rawValidators=[];_rawAsyncValidators=[];_setValidators(n){this._rawValidators=n||[],this._composedValidatorFn=fg(this._rawValidators)}_setAsyncValidators(n){this._rawAsyncValidators=n||[],this._composedAsyncValidatorFn=pg(this._rawAsyncValidators)}get validator(){return this._composedValidatorFn||null}get asyncValidator(){return this._composedAsyncValidatorFn||null}_onDestroyCallbacks=[];_registerOnDestroy(n){this._onDestroyCallbacks.push(n)}_invokeOnDestroyCallbacks(){this._onDestroyCallbacks.forEach(n=>n()),this._onDestroyCallbacks=[]}reset(n=void 0){this.control?.reset(n)}hasError(n,t){return this.control?this.control.hasError(n,t):!1}getError(n,t){return this.control?this.control.getError(n,t):null}},$n=class extends tu{name;get formDirective(){return null}get path(){return null}};var Ls="VALID",Xd="INVALID",Go="PENDING",js="DISABLED",Gi=class{},nu=class extends Gi{value;source;constructor(n,t){super(),this.value=n,this.source=t}},Bs=class extends Gi{pristine;source;constructor(n,t){super(),this.pristine=n,this.source=t}},zs=class extends Gi{touched;source;constructor(n,t){super(),this.touched=n,this.source=t}},qo=class extends Gi{status;source;constructor(n,t){super(),this.status=n,this.source=t}},iu=class extends Gi{source;constructor(n){super(),this.source=n}},Ko=class extends Gi{source;constructor(n){super(),this.source=n}};function hg(e){return(cu(e)?e.validators:e)||null}function UR(e){return Array.isArray(e)?fg(e):e||null}function gg(e,n){return(cu(n)?n.asyncValidators:e)||null}function HR(e){return Array.isArray(e)?pg(e):e||null}function cu(e){return e!=null&&!Array.isArray(e)&&typeof e=="object"}function W0(e,n,t){let i=e.controls;if(!(n?Object.keys(i):i).length)throw new E(1e3,"");if(!Y0(i,t))throw new E(1001,"")}function K0(e,n,t){e._forEachChild((i,r)=>{if(t[r]===void 0)throw new E(-1002,"")})}var $R=Symbol();var Yo=class{_pendingDirty=!1;_hasOwnPendingAsyncValidator=null;_pendingTouched=!1;_onCollectionChange=()=>{};_updateOn;_hasRequired=A(!1);_parent=null;_asyncValidationSubscription;_composedValidatorFn;_composedAsyncValidatorFn;_rawValidators;_rawAsyncValidators;value;constructor(n,t){this[$R]=!0,this._assignValidators(n),this._assignAsyncValidators(t)}get validator(){return this._composedValidatorFn}set validator(n){this._rawValidators=this._composedValidatorFn=n,this._updateHasRequiredValidator()}get asyncValidator(){return this._composedAsyncValidatorFn}set asyncValidator(n){this._rawAsyncValidators=this._composedAsyncValidatorFn=n}get parent(){return this._parent}get status(){return ne(this.statusReactive)}set status(n){ne(()=>this.statusReactive.set(n))}_status=tt(()=>this.statusReactive());statusReactive=A(void 0);get valid(){return this.status===Ls}get invalid(){return this.status===Xd}get pending(){return this.status===Go}get disabled(){return this.status===js}get enabled(){return this.status!==js}get errors(){return ne(this.errorsReactive)}set errors(n){ne(()=>this.errorsReactive.set(n))}_errors=tt(()=>this.errorsReactive());errorsReactive=A(null);get pristine(){return ne(this.pristineReactive)}set pristine(n){ne(()=>this.pristineReactive.set(n))}_pristine=tt(()=>this.pristineReactive());pristineReactive=A(!0);get dirty(){return!this.pristine}get touched(){return ne(this.touchedReactive)}set touched(n){ne(()=>this.touchedReactive.set(n))}_touched=tt(()=>this.touchedReactive());touchedReactive=A(!1);get untouched(){return!this.touched}_events=new k;events=this._events.asObservable();valueChanges;statusChanges;get updateOn(){return this._updateOn?this._updateOn:this.parent?this.parent.updateOn:"change"}setValidators(n){this._assignValidators(n)}setAsyncValidators(n){this._assignAsyncValidators(n)}addValidators(n){this.setValidators(N0(n,this._rawValidators))}addAsyncValidators(n){this.setAsyncValidators(N0(n,this._rawAsyncValidators))}removeValidators(n){this.setValidators(T0(n,this._rawValidators))}removeAsyncValidators(n){this.setAsyncValidators(T0(n,this._rawAsyncValidators))}hasValidator(n){return eu(this._rawValidators,n)}hasAsyncValidator(n){return eu(this._rawAsyncValidators,n)}clearValidators(){this.validator=null}clearAsyncValidators(){this.asyncValidator=null}markAsTouched(n={}){let t=this.touched===!1;this.touched=!0;let i=n.sourceControl??this;n.onlySelf||this._parent?.markAsTouched($(v({},n),{sourceControl:i})),t&&n.emitEvent!==!1&&this._events.next(new zs(!0,i))}markAllAsDirty(n={}){this.markAsDirty({onlySelf:!0,emitEvent:n.emitEvent,sourceControl:this}),this._forEachChild(t=>t.markAllAsDirty(n))}markAllAsTouched(n={}){this.markAsTouched({onlySelf:!0,emitEvent:n.emitEvent,sourceControl:this}),this._forEachChild(t=>t.markAllAsTouched(n))}markAsUntouched(n={}){let t=this.touched===!0;this.touched=!1,this._pendingTouched=!1;let i=n.sourceControl??this;this._forEachChild(r=>{r.markAsUntouched({onlySelf:!0,emitEvent:n.emitEvent,sourceControl:i})}),n.onlySelf||this._parent?._updateTouched(n,i),t&&n.emitEvent!==!1&&this._events.next(new zs(!1,i))}markAsDirty(n={}){let t=this.pristine===!0;this.pristine=!1;let i=n.sourceControl??this;n.onlySelf||this._parent?.markAsDirty($(v({},n),{sourceControl:i})),t&&n.emitEvent!==!1&&this._events.next(new Bs(!1,i))}markAsPristine(n={}){let t=this.pristine===!1;this.pristine=!0,this._pendingDirty=!1;let i=n.sourceControl??this;this._forEachChild(r=>{r.markAsPristine({onlySelf:!0,emitEvent:n.emitEvent})}),n.onlySelf||this._parent?._updatePristine(n,i),t&&n.emitEvent!==!1&&this._events.next(new Bs(!0,i))}markAsPending(n={}){this.status=Go;let t=n.sourceControl??this;n.emitEvent!==!1&&(this._events.next(new qo(this.status,t)),this.statusChanges.emit(this.status)),n.onlySelf||this._parent?.markAsPending($(v({},n),{sourceControl:t}))}disable(n={}){let t=this._parentMarkedDirty(n.onlySelf);this.status=js,this.errors=null,this._forEachChild(r=>{r.disable($(v({},n),{onlySelf:!0}))}),this._updateValue();let i=n.sourceControl??this;n.emitEvent!==!1&&(this._events.next(new nu(this.value,i)),this._events.next(new qo(this.status,i)),this.valueChanges.emit(this.value),this.statusChanges.emit(this.status)),this._updateAncestors($(v({},n),{skipPristineCheck:t}),this),this._onDisabledChange.forEach(r=>r(!0))}enable(n={}){let t=this._parentMarkedDirty(n.onlySelf);this.status=Ls,this._forEachChild(i=>{i.enable($(v({},n),{onlySelf:!0}))}),this.updateValueAndValidity({onlySelf:!0,emitEvent:n.emitEvent}),this._updateAncestors($(v({},n),{skipPristineCheck:t}),this),this._onDisabledChange.forEach(i=>i(!1))}_updateAncestors(n,t){n.onlySelf||(this._parent?.updateValueAndValidity(n),n.skipPristineCheck||this._parent?._updatePristine({},t),this._parent?._updateTouched({},t))}setParent(n){this._parent=n}getRawValue(){return this.value}updateValueAndValidity(n={}){if(this._setInitialStatus(),this._updateValue(),this.enabled){let i=this._cancelExistingSubscription();this.errors=this._runValidator(),this.status=this._calculateStatus(),(this.status===Ls||this.status===Go)&&this._runAsyncValidator(i,n.emitEvent)}let t=n.sourceControl??this;n.emitEvent!==!1&&(this._events.next(new nu(this.value,t)),this._events.next(new qo(this.status,t)),this.valueChanges.emit(this.value),this.statusChanges.emit(this.status)),n.onlySelf||this._parent?.updateValueAndValidity($(v({},n),{sourceControl:t}))}_updateTreeValidity(n={emitEvent:!0}){this._forEachChild(t=>t._updateTreeValidity(n)),this.updateValueAndValidity({onlySelf:!0,emitEvent:n.emitEvent})}_setInitialStatus(){this.status=this._allControlsDisabled()?js:Ls}_runValidator(){return this.validator?this.validator(this):null}_runAsyncValidator(n,t){if(this.asyncValidator){this.status=Go,this._hasOwnPendingAsyncValidator={emitEvent:t!==!1,shouldHaveEmitted:n!==!1};let i=V0(this.asyncValidator(this));this._asyncValidationSubscription=i.subscribe(r=>{this._hasOwnPendingAsyncValidator=null,this.setErrors(r,{emitEvent:t,shouldHaveEmitted:n})})}}_cancelExistingSubscription(){if(this._asyncValidationSubscription){this._asyncValidationSubscription.unsubscribe();let n=(this._hasOwnPendingAsyncValidator?.emitEvent||this._hasOwnPendingAsyncValidator?.shouldHaveEmitted)??!1;return this._hasOwnPendingAsyncValidator=null,n}return!1}setErrors(n,t={}){this.errors=n,this._updateControlsErrors(t.emitEvent!==!1,this,t.shouldHaveEmitted)}get(n){let t=n;return t==null||(Array.isArray(t)||(t=t.split(".")),t.length===0)?null:t.reduce((i,r)=>i&&i._find(r),this)}getError(n,t){let i=t?this.get(t):this;return i?.errors?i.errors[n]:null}hasError(n,t){return!!this.getError(n,t)}get root(){let n=this;for(;n._parent;)n=n._parent;return n}_updateControlsErrors(n,t,i){this.status=this._calculateStatus(),n&&this.statusChanges.emit(this.status),(n||i)&&this._events.next(new qo(this.status,t)),this._parent&&this._parent._updateControlsErrors(n,t,i)}_initObservables(){this.valueChanges=new te,this.statusChanges=new te}_calculateStatus(){return this._allControlsDisabled()?js:this.errors?Xd:this._hasOwnPendingAsyncValidator||this._anyControlsHaveStatus(Go)?Go:this._anyControlsHaveStatus(Xd)?Xd:Ls}_anyControlsHaveStatus(n){return this._anyControls(t=>t.status===n)}_anyControlsDirty(){return this._anyControls(n=>n.dirty)}_anyControlsTouched(){return this._anyControls(n=>n.touched)}_updatePristine(n,t){let i=!this._anyControlsDirty(),r=this.pristine!==i;this.pristine=i,n.onlySelf||this._parent?._updatePristine(n,t),r&&this._events.next(new Bs(this.pristine,t))}_updateTouched(n={},t){this.touched=this._anyControlsTouched(),this._events.next(new zs(this.touched,t)),n.onlySelf||this._parent?._updateTouched(n,t)}_onDisabledChange=[];_registerOnCollectionChange(n){this._onCollectionChange=n}_setUpdateStrategy(n){cu(n)&&n.updateOn!=null&&(this._updateOn=n.updateOn)}_parentMarkedDirty(n){return!n&&!!this._parent?.dirty&&!this._parent._anyControlsDirty()}_find(n){return null}_assignValidators(n){this._rawValidators=Array.isArray(n)?n.slice():n,this._composedValidatorFn=UR(this._rawValidators),this._updateHasRequiredValidator()}_assignAsyncValidators(n){this._rawAsyncValidators=Array.isArray(n)?n.slice():n,this._composedAsyncValidatorFn=HR(this._rawAsyncValidators)}_updateHasRequiredValidator(){ne(()=>this._hasRequired.set(this.hasValidator(Us.required)))}};function Y0(e,n){return Object.hasOwn(e,n)}function GR(e){return e.tagName==="INPUT"||e.tagName==="SELECT"||e.tagName==="TEXTAREA"}function qR(e,n,t,i){switch(t){case"name":e.setAttribute(n,t,i);break;case"disabled":case"readonly":case"required":i?e.setAttribute(n,t,""):e.removeAttribute(n,t);break;case"max":case"min":case"minLength":case"maxLength":i!==void 0?e.setAttribute(n,t,i.toString()):e.removeAttribute(n,t);break}}var sg=class{kind;context;control;message;constructor({kind:n,context:t,control:i}){this.kind=n,this.context=t,this.control=i}},WR=new _(""),du=new _("",{factory:()=>uu}),uu="always";function KR(e,n){return[...n.path,e]}function YR(e,n,t=uu){mu(e,n),n.valueAccessor.writeValue(e.value),(e.disabled||t==="always")&&n.valueAccessor.setDisabledState?.(e.disabled),QR(e,n),JR(e,n),XR(e,n),ZR(e,n)}function k0(e,n,t=!0){let i=()=>{};n?.valueAccessor?.registerOnChange(i),n?.valueAccessor?.registerOnTouched(i),ou(e,n),e&&(n._invokeOnDestroyCallbacks(),e._registerOnCollectionChange(()=>{}))}function ru(e,n){e.forEach(t=>{t.registerOnValidatorChange&&t.registerOnValidatorChange(n)})}function ZR(e,n){if(n.valueAccessor.setDisabledState){let t=i=>{n.valueAccessor.setDisabledState(i)};e.registerOnDisabledChange(t),n._registerOnDestroy(()=>{e._unregisterOnDisabledChange(t)})}}function mu(e,n){let t=G0(e);n.validator!==null?e.setValidators(M0(t,n.validator)):typeof t=="function"&&e.setValidators([t]);let i=q0(e);n.asyncValidator!==null?e.setAsyncValidators(M0(i,n.asyncValidator)):typeof i=="function"&&e.setAsyncValidators([i]);let r=()=>e.updateValueAndValidity();ru(n._rawValidators,r),ru(n._rawAsyncValidators,r)}function ou(e,n){let t=!1;if(e!==null){if(n.validator!==null){let r=G0(e);if(Array.isArray(r)&&r.length>0){let o=r.filter(a=>a!==n.validator);o.length!==r.length&&(t=!0,e.setValidators(o))}}if(n.asyncValidator!==null){let r=q0(e);if(Array.isArray(r)&&r.length>0){let o=r.filter(a=>a!==n.asyncValidator);o.length!==r.length&&(t=!0,e.setAsyncValidators(o))}}}let i=()=>{};return ru(n._rawValidators,i),ru(n._rawAsyncValidators,i),t}function QR(e,n){n.valueAccessor.registerOnChange(t=>{e._pendingValue=t,e._pendingChange=!0,e._pendingDirty=!0,e.updateOn==="change"&&Z0(e,n)})}function XR(e,n){n.valueAccessor.registerOnTouched(()=>{e._pendingTouched=!0,e.updateOn==="blur"&&e._pendingChange&&Z0(e,n),e.updateOn!=="submit"&&e.markAsTouched()})}function Z0(e,n){e._pendingDirty&&e.markAsDirty(),e.setValue(e._pendingValue,{emitModelToViewChange:!1}),n.viewToModelUpdate(e._pendingValue),e._pendingChange=!1}function JR(e,n){let t=(i,r)=>{n.valueAccessor.writeValue(i),r&&n.viewToModelUpdate(i)};e.registerOnChange(t),n._registerOnDestroy(()=>{e._unregisterOnChange(t)})}function Q0(e,n){e==null,mu(e,n)}function eO(e,n){return ou(e,n)}function tO(e,n){if(!Object.hasOwn(e,"model"))return!1;let t=e.model;return t.isFirstChange()?!0:!Object.is(n,t.currentValue)}function nO(e){return Object.getPrototypeOf(e.constructor)===NR}function X0(e,n){e._syncPendingControls(),n.forEach(t=>{let i=t.control;i.updateOn==="submit"&&i._pendingChange&&(t.viewToModelUpdate(i._pendingValue),i._pendingChange=!1)})}function iO(e,n){if(!n)return null;Array.isArray(n);let t,i,r;return n.forEach(o=>{o.constructor===su?t=o:nO(o)?i=o:r=o}),r||i||t||null}function rO(e,n){let t=e.indexOf(n);t>-1&&e.splice(t,1)}var oO=(()=>{class e{_validator=Jd;_onChange;get _enabled(){return this.enabledReactive()}enabledReactive=A(void 0);ngOnChanges(t){if(this.inputName in t){let i=this.normalizeInput(t[this.inputName].currentValue),r=this.enabled(i);this.enabledReactive.set(r),this._validator=r?this.createValidator(i):Jd,this._onChange?.()}}validate(t){return this._validator(t)}registerOnValidatorChange(t){this._onChange=t}enabled(t){return t!=null}static \u0275fac=function(i){return new(i||e)};static \u0275dir=M({type:e,features:[Je]})}return e})();var aO={provide:lu,useExisting:en(()=>J0),multi:!0};var J0=(()=>{class e extends oO{required;inputName="required";normalizeInput=we;createValidator=t=>L0;enabled(t){return t}static \u0275fac=(()=>{let t;return function(r){return(t||(t=et(e)))(r||e)}})();static \u0275dir=M({type:e,selectors:[["","required","","formControlName","",3,"type","checkbox"],["","required","","formControl","",3,"type","checkbox"],["","required","","ngModel","",3,"type","checkbox"]],hostVars:1,hostBindings:function(i,r){i&2&&Ee("required",r._enabled?"":null)},inputs:{required:"required"},standalone:!1,features:[je([aO]),_e]})}return e})();var sO={provide:WR,useFactory:()=>{let e=u(qi,{self:!0});return{setParseErrors:n=>{e.setParseErrorSource(n)},set onReset(n){e.onReset=n}}}},qi=class extends tu{_parent=null;name=null;valueAccessor=null;isCustomControlBased=!1;customControlHost;userOnReset;resetSubscription;set onReset(n){this.userOnReset=n,this.subscribeToReset(this.control)}subscribeToReset(n){this.resetSubscription?.unsubscribe(),this.resetSubscription=void 0,n&&this.userOnReset&&(this.resetSubscription=n.events.subscribe(t=>{if(!(t instanceof Ko)||this.control!==n)return;let i=n.value;this.customControlBindings&&this.customControlHost&&(this.discardPendingCustomValue(n),this.customControlBindings.value=i,this.customControlHost.setCustomControlModelInput(i)),this.userOnReset?.(i)}),this.subscription?.add(this.resetSubscription))}isNativeFormElement=!1;rawValueAccessors;_selectedValueAccessor=null;get selectedValueAccessor(){return this.isCustomControlBased?null:this._selectedValueAccessor??=iO(this,this.rawValueAccessors)}parseErrorsValidator=null;renderer;injector;requiredValidatorViaDi;subscription;customControlBindings=null;pendingCustomValue=void 0;hasPendingCustomValue=!1;constructor(n,t,i){if(super(),this.injector=n,this.renderer=t,this.rawValueAccessors=i,i?.length)try{this.valueAccessor=this.selectedValueAccessor}catch(r){}this.injector?.get(Xe)?.onDestroy(()=>{this.removeParseErrorsValidator(this.control),this.subscription?.unsubscribe()})}setupCustomControl(){this.subscription?.unsubscribe();let n=this.control,t=this.injector?.get($e);if(!n||!t)return;mu(n,this);let i=t.markForCheck.bind(t);if(this.subscription=new pe,this.subscription.add(()=>this.discardPendingCustomValue(n)),typeof n.registerOnChange=="function"){let r=(o,a)=>{this.discardPendingCustomValue(n),a&&this.viewToModelUpdate(o),i()};n.registerOnChange(r),this.subscription.add(()=>n._unregisterOnChange(r))}this.subscription.add(n.valueChanges.subscribe(i)),this.subscription.add(n.statusChanges.subscribe(i)),this.subscribeToReset(n),this.parseErrorsValidator&&n.addValidators(this.parseErrorsValidator)}ngControlCreate(n){!n.nativeElement.hasAttribute?.("ngNoCva")&&(this.rawValueAccessors&&this.rawValueAccessors.length>0||this.valueAccessor!==null)||!n.customControl||(this.isCustomControlBased=!0,this.customControlHost=n,this.valueAccessor=null,this._selectedValueAccessor=null,n.listenToCustomControlModel(r=>{let o=this.control;o&&(o._pendingValue=r,o._pendingChange=!0,o._pendingDirty=!0,this.pendingCustomValue=r,this.hasPendingCustomValue=!0,o.updateOn==="change"&&this.updateControlFromCustom(o))}),n.listenToCustomControlOutput("touch",()=>{let r=this.control;r&&(r._pendingTouched=!0,r.updateOn==="blur"&&r._pendingChange&&this.updateControlFromCustom(r),r.updateOn!=="submit"&&r.markAsTouched())}),this.customControlBindings={},this.isNativeFormElement=GR(n.nativeElement),this.requiredValidatorViaDi=this._rawValidators.find(r=>r instanceof J0))}updateControlFromCustom(n){let t=n._pendingValue;n._pendingChange=!1,this.clearPendingCustomValue(),this.customControlBindings&&(this.customControlBindings.value=t),n._pendingDirty&&n.markAsDirty(),n.setValue(t,{emitModelToViewChange:!1}),this.viewToModelUpdate(n.value)}discardPendingCustomValue(n){this.hasPendingCustomValue&&(this.customControlBindings&&(this.customControlBindings.value=this.pendingCustomValue),this.clearPendingCustomValue(),n._pendingValue=n.value,n._pendingChange=!1,n._pendingDirty=!1)}clearPendingCustomValue(){this.pendingCustomValue=void 0,this.hasPendingCustomValue=!1}ngControlUpdate(n){if(!this.isCustomControlBased)return;let t=this.control,i=this.customControlBindings;if(!t||!i)return;this.hasPendingCustomValue&&!t._pendingChange&&(i.value=this.pendingCustomValue,this.clearPendingCustomValue()),t._status(),t._errors(),Object.is(i.value,t.value)||(this.discardPendingCustomValue(t),i.value=t.value,n.setCustomControlModelInput(t.value)),this.bindControlProperty(n,i,"touched",t.touched),this.bindControlProperty(n,i,"dirty",t.dirty),this.bindControlProperty(n,i,"valid",t.valid),this.bindControlProperty(n,i,"invalid",t.invalid),this.bindControlProperty(n,i,"pending",t.pending),this.bindControlProperty(n,i,"disabled",t.disabled);let r=this.requiredValidatorViaDi;if(r){let a=this.isRequired;n.setInputOnDirectives("required",a,(s,l)=>l!==r&&s!==a)}else this.bindControlProperty(n,i,"required",this.isRequired);let o=t.errors;if(i.errors!==o){i.errors=o;let a=this._convertErrors(o);n.setInputOnDirectives("errors",a)}}get isRequired(){return(this.requiredValidatorViaDi?._enabled||this.control?._hasRequired())??!1}bindControlProperty(n,t,i,r){if(t[i]===r)return;t[i]=r;let o=n.setInputOnDirectives(i,r);this.isNativeFormElement&&!o&&(i==="disabled"||i==="required")&&this.renderer&&qR(this.renderer,n.nativeElement,i,r)}_convertErrors(n){if(n===null)return[];let t=this.control;return Object.entries(n).map(([i,r])=>new sg({context:r,kind:i,control:t}))}setParseErrorSource(n){if(n===void 0)return;let t=null,i=tt(()=>{let r=n();return r.length===0?null:r.reduce((o,a)=>(o[a.kind]=a,o),{})});this.parseErrorsValidator=()=>(t=ne(i),t),on(()=>{let r=i();r!==t&&(t=r,this.control?.updateValueAndValidity({emitEvent:!1}),this.injector?.get($e)?.markForCheck())},{injector:this.injector})}removeParseErrorsValidator(n){this.parseErrorsValidator&&(n?.removeValidators(this.parseErrorsValidator),n?.updateValueAndValidity({emitEvent:!1}))}},au=class{_cd;constructor(n){this._cd=n}get isTouched(){return this._cd?.control?._touched?.(),!!this._cd?.control?.touched}get isUntouched(){return!!this._cd?.control?.untouched}get isPristine(){return this._cd?.control?._pristine?.(),!!this._cd?.control?.pristine}get isDirty(){return!!this._cd?.control?.dirty}get isValid(){return this._cd?.control?._status?.(),!!this._cd?.control?.valid}get isInvalid(){return!!this._cd?.control?.invalid}get isPending(){return!!this._cd?.control?.pending}get isSubmitted(){return this._cd?._submitted?.(),!!this._cd?.submitted}};var eS=(()=>{class e extends au{constructor(t){super(t)}static \u0275fac=function(i){return new(i||e)(he(qi,2))};static \u0275dir=M({type:e,selectors:[["","formControlName",""],["","ngModel",""],["","formControl",""]],hostVars:14,hostBindings:function(i,r){i&2&&Z("ng-untouched",r.isUntouched)("ng-touched",r.isTouched)("ng-pristine",r.isPristine)("ng-dirty",r.isDirty)("ng-valid",r.isValid)("ng-invalid",r.isInvalid)("ng-pending",r.isPending)},standalone:!1,features:[_e]})}return e})(),fu=(()=>{class e extends au{constructor(t){super(t)}static \u0275fac=function(i){return new(i||e)(he($n,10))};static \u0275dir=M({type:e,selectors:[["","formGroupName",""],["","formArrayName",""],["","ngModelGroup",""],["","formGroup",""],["","formArray",""],["form",3,"ngNoForm",""],["","ngForm",""]],hostVars:16,hostBindings:function(i,r){i&2&&Z("ng-untouched",r.isUntouched)("ng-touched",r.isTouched)("ng-pristine",r.isPristine)("ng-dirty",r.isDirty)("ng-valid",r.isValid)("ng-invalid",r.isInvalid)("ng-pending",r.isPending)("ng-submitted",r.isSubmitted)},standalone:!1,features:[_e]})}return e})(),Wi=class extends Yo{constructor(n,t,i){super(hg(t),gg(i,t)),this.controls=n,this._initObservables(),this._setUpdateStrategy(t),this._setUpControls(),this.updateValueAndValidity({onlySelf:!0,emitEvent:!!this.asyncValidator})}controls;registerControl(n,t){let i=this._find(n);return i||(this.controls[n]=t,t.setParent(this),t._registerOnCollectionChange(this._onCollectionChange),t)}addControl(n,t,i={}){this.registerControl(n,t),this.updateValueAndValidity({emitEvent:i.emitEvent}),this._onCollectionChange()}removeControl(n,t={}){let i=this._find(n);i&&i._registerOnCollectionChange(()=>{}),delete this.controls[n],this.updateValueAndValidity({emitEvent:t.emitEvent}),this._onCollectionChange()}setControl(n,t,i={}){let r=this._find(n);r&&r._registerOnCollectionChange(()=>{}),delete this.controls[n],t&&this.registerControl(n,t),this.updateValueAndValidity({emitEvent:i.emitEvent}),this._onCollectionChange()}contains(n){return this._find(n)?.enabled===!0}setValue(n,t={}){ne(()=>{K0(this,!0,n),Object.keys(n).forEach(i=>{W0(this,!0,i),this.controls[i].setValue(n[i],{onlySelf:!0,emitEvent:t.emitEvent})}),this.updateValueAndValidity(t)})}patchValue(n,t={}){n!=null&&(Object.keys(n).forEach(i=>{let r=this._find(i);r&&r.patchValue(n[i],{onlySelf:!0,emitEvent:t.emitEvent})}),this.updateValueAndValidity(t))}reset(n={},t={}){this._forEachChild((i,r)=>{i.reset(n?n[r]:null,$(v({},t),{onlySelf:!0}))}),this._updatePristine(t,this),this._updateTouched(t,this),this.updateValueAndValidity(t),t?.emitEvent!==!1&&this._events.next(new Ko(this))}getRawValue(){return this._reduceChildren({},(n,t,i)=>(n[i]=t.getRawValue(),n))}_syncPendingControls(){let n=this._reduceChildren(!1,(t,i)=>i._syncPendingControls()?!0:t);return n&&this.updateValueAndValidity({onlySelf:!0}),n}_forEachChild(n){Object.keys(this.controls).forEach(t=>{let i=this.controls[t];i&&n(i,t)})}_setUpControls(){this._forEachChild(n=>{n.setParent(this),n._registerOnCollectionChange(this._onCollectionChange)})}_updateValue(){this.value=this._reduceValue()}_anyControls(n){for(let[t,i]of Object.entries(this.controls))if(this.contains(t)&&n(i))return!0;return!1}_reduceValue(){let n={};return this._reduceChildren(n,(t,i,r)=>((i.enabled||this.disabled)&&(t[r]=i.value),t))}_reduceChildren(n,t){let i=n;return this._forEachChild((r,o)=>{i=t(i,r,o)}),i}_allControlsDisabled(){for(let n of Object.keys(this.controls))if(this.controls[n].enabled)return!1;return Object.keys(this.controls).length>0||this.disabled}_find(n){return Y0(this.controls,n)?this.controls[n]:null}};var lg=class extends Wi{};var lO={provide:$n,useExisting:en(()=>Hs)},Vs=Promise.resolve(),Hs=(()=>{class e extends $n{callSetDisabledState;get submitted(){return ne(this.submittedReactive)}_submitted=tt(()=>this.submittedReactive());submittedReactive=A(!1);_directives=new Set;form;ngSubmit=new te;options;constructor(t,i,r){super(),this.callSetDisabledState=r,this.form=new Wi({},fg(t),pg(i))}ngAfterViewInit(){this._setUpdateStrategy()}get formDirective(){return this}get control(){return this.form}get path(){return[]}get controls(){return this.form.controls}addControl(t){Vs.then(()=>{let i=this._findContainer(t.path);t.control=i.registerControl(t.name,t.control),t._setupWithForm(this.callSetDisabledState),t.control.updateValueAndValidity({emitEvent:!1}),this._directives.add(t)})}getControl(t){return this.form.get(t.path)}removeControl(t){Vs.then(()=>{this._findContainer(t.path)?.removeControl(t.name),this._directives.delete(t)})}addFormGroup(t){Vs.then(()=>{let i=this._findContainer(t.path),r=new Wi({});Q0(r,t),i.registerControl(t.name,r),r.updateValueAndValidity({emitEvent:!1})})}removeFormGroup(t){Vs.then(()=>{this._findContainer(t.path)?.removeControl?.(t.name)})}getFormGroup(t){return this.form.get(t.path)}updateModel(t,i){Vs.then(()=>{this.form.get(t.path).setValue(i)})}setValue(t){this.control.setValue(t)}onSubmit(t){return this.submittedReactive.set(!0),X0(this.form,this._directives),this.ngSubmit.emit(t),this.form._events.next(new iu(this.control)),t?.target?.method==="dialog"}onReset(){this.resetForm()}resetForm(t=void 0){this.form.reset(t),this.submittedReactive.set(!1)}_setUpdateStrategy(){this.options&&this.options.updateOn!=null&&(this.form._updateOn=this.options.updateOn)}_findContainer(t){return t.pop(),t.length?this.form.get(t):this.form}static \u0275fac=function(i){return new(i||e)(he(lu,10),he(mg,10),he(du,8))};static \u0275dir=M({type:e,selectors:[["form",3,"ngNoForm","",3,"formGroup","",3,"formArray",""],["ng-form"],["","ngForm",""]],hostBindings:function(i,r){i&1&&be("submit",function(a){return r.onSubmit(a)})("reset",function(){return r.onReset()})},inputs:{options:[0,"ngFormOptions","options"]},outputs:{ngSubmit:"ngSubmit"},exportAs:["ngForm"],standalone:!1,features:[je([lO]),_e]})}return e})();function A0(e,n){let t=e.indexOf(n);t>-1&&e.splice(t,1)}function R0(e){return typeof e=="object"&&e!==null&&Object.keys(e).length===2&&"value"in e&&"disabled"in e}var Wo=class extends Yo{defaultValue=null;_onChange=[];_pendingValue;_pendingChange=!1;constructor(n=null,t,i){super(hg(t),gg(i,t)),this._applyFormState(n),this._setUpdateStrategy(t),this._initObservables(),this.updateValueAndValidity({onlySelf:!0,emitEvent:!!this.asyncValidator}),cu(t)&&(t.nonNullable||t.initialValueIsDefault)&&(R0(n)?this.defaultValue=n.value:this.defaultValue=n)}setValue(n,t={}){ne(()=>{this.value=this._pendingValue=n,this._onChange.length&&t.emitModelToViewChange!==!1&&this._onChange.forEach(i=>i(this.value,t.emitViewToModelChange!==!1)),this.updateValueAndValidity(t)})}patchValue(n,t={}){this.setValue(n,t)}reset(n=this.defaultValue,t={}){this._applyFormState(n),this.markAsPristine(t),this.markAsUntouched(t),this.setValue(this.value,t),t.overwriteDefaultValue&&(this.defaultValue=this.value),this._pendingChange=!1,t?.emitEvent!==!1&&this._events.next(new Ko(this))}_updateValue(){}_anyControls(n){return!1}_allControlsDisabled(){return this.disabled}registerOnChange(n){this._onChange.push(n)}_unregisterOnChange(n){A0(this._onChange,n)}registerOnDisabledChange(n){this._onDisabledChange.push(n)}_unregisterOnDisabledChange(n){A0(this._onDisabledChange,n)}_forEachChild(n){}_syncPendingControls(){return this.updateOn==="submit"&&(this._pendingDirty&&this.markAsDirty(),this._pendingTouched&&this.markAsTouched(),this._pendingChange)?(this.setValue(this._pendingValue,{onlySelf:!0,emitModelToViewChange:!1}),!0):!1}_applyFormState(n){R0(n)?(this.value=this._pendingValue=n.value,n.disabled?this.disable({onlySelf:!0,emitEvent:!1}):this.enable({onlySelf:!0,emitEvent:!1})):this.value=this._pendingValue=n}};var cO=e=>e instanceof Wo;var dO=(()=>{class e extends $n{callSetDisabledState;get submitted(){return ne(this._submittedReactive)}set submitted(t){this._submittedReactive.set(t)}_submitted=tt(()=>this._submittedReactive());_submittedReactive=A(!1);_oldForm;_onCollectionChange=()=>this._updateDomValue();directives=[];constructor(t,i,r){super(),this.callSetDisabledState=r,this._setValidators(t),this._setAsyncValidators(i)}ngOnChanges(t){this.onChanges(t)}ngOnDestroy(){this.onDestroy()}onChanges(t){if(!this.form)throw new E(1052,!1);Object.hasOwn(t,"form")&&(this._updateValidators(),this._updateDomValue(),this._updateRegistrations(),this._oldForm=this.form)}onDestroy(){this.form&&(ou(this.form,this),this.form._onCollectionChange===this._onCollectionChange&&this.form._registerOnCollectionChange(()=>{}))}get formDirective(){return this}get path(){return[]}addControl(t){let i=this.form.get(t.path);if(!i)throw new E(-1055,!1);return t._setupWithForm(i,this.callSetDisabledState),i.updateValueAndValidity({emitEvent:!1}),this.directives.push(t),i}getControl(t){return this.form.get(t.path)}removeControl(t){k0(t.control||null,t,!1),rO(this.directives,t)}addFormGroup(t){this._setUpFormContainer(t)}removeFormGroup(t){this._cleanUpFormContainer(t)}getFormGroup(t){return this.form.get(t.path)}getFormArray(t){return this.form.get(t.path)}addFormArray(t){this._setUpFormContainer(t)}removeFormArray(t){this._cleanUpFormContainer(t)}updateModel(t,i){this.form.get(t.path).setValue(i)}onReset(){this.resetForm()}resetForm(t=void 0,i={}){this.form.reset(t,i),this._submittedReactive.set(!1)}onSubmit(t){return this.submitted=!0,X0(this.form,this.directives),this.ngSubmit.emit(t),this.form._events.next(new iu(this.control)),t?.target?.method==="dialog"}_updateDomValue(){this.directives.forEach(t=>{let i=t.control,r=this.form.get(t.path);i!==r&&(k0(i||null,t),cO(r)&&t._setupWithForm(r,this.callSetDisabledState))}),this.form._updateTreeValidity({emitEvent:!1})}_setUpFormContainer(t){let i=this.form.get(t.path);Q0(i,t),i.updateValueAndValidity({emitEvent:!1})}_cleanUpFormContainer(t){let i=this.form?.get(t.path);i&&eO(i,t)&&i.updateValueAndValidity({emitEvent:!1})}_updateRegistrations(){this.form._registerOnCollectionChange(this._onCollectionChange),this._oldForm?._registerOnCollectionChange(()=>{})}_updateValidators(){mu(this.form,this),this._oldForm&&ou(this._oldForm,this)}static \u0275fac=function(i){return new(i||e)(he(lu,10),he(mg,10),he(du,8))};static \u0275dir=M({type:e,features:[_e,Je]})}return e})(),uO={provide:$n,useExisting:en(()=>$s)},$s=(()=>{class e extends dO{form=null;ngSubmit=new te;get control(){return this.form}static \u0275fac=(()=>{let t;return function(r){return(t||(t=et(e)))(r||e)}})();static \u0275dir=M({type:e,selectors:[["","formGroup",""]],hostBindings:function(i,r){i&1&&be("submit",function(a){return r.onSubmit(a)})("reset",function(){return r.onReset()})},inputs:{form:[0,"formGroup","form"]},outputs:{ngSubmit:"ngSubmit"},exportAs:["ngForm"],standalone:!1,features:[je([uO]),_e]})}return e})();var pu=(()=>{class e{static \u0275fac=function(i){return new(i||e)};static \u0275dir=M({type:e,selectors:[["form",3,"ngNoForm","",3,"ngNativeValidate",""]],hostAttrs:["novalidate",""],standalone:!1})}return e})();var cg=class extends Yo{constructor(n,t,i){super(hg(t),gg(i,t)),this.controls=n,this._initObservables(),this._setUpdateStrategy(t),this._setUpControls(),this.updateValueAndValidity({onlySelf:!0,emitEvent:!!this.asyncValidator})}controls;at(n){return this.controls[this._adjustIndex(n)]}push(n,t={}){Array.isArray(n)?n.forEach(i=>{this.controls.push(i),this._registerControl(i)}):(this.controls.push(n),this._registerControl(n)),this.updateValueAndValidity({emitEvent:t.emitEvent}),this._onCollectionChange()}insert(n,t,i={}){this.controls.splice(n,0,t),this._registerControl(t),this.updateValueAndValidity({emitEvent:i.emitEvent})}removeAt(n,t={}){let i=this._adjustIndex(n);i<0&&(i=0),this.controls[i]&&this.controls[i]._registerOnCollectionChange(()=>{}),this.controls.splice(i,1),this.updateValueAndValidity({emitEvent:t.emitEvent})}setControl(n,t,i={}){let r=this._adjustIndex(n);r<0&&(r=0),this.controls[r]&&this.controls[r]._registerOnCollectionChange(()=>{}),this.controls.splice(r,1),t&&(this.controls.splice(r,0,t),this._registerControl(t)),this.updateValueAndValidity({emitEvent:i.emitEvent}),this._onCollectionChange()}get length(){return this.controls.length}setValue(n,t={}){ne(()=>{K0(this,!1,n),n.forEach((i,r)=>{W0(this,!1,r),this.at(r).setValue(i,{onlySelf:!0,emitEvent:t.emitEvent})}),this.updateValueAndValidity(t)})}patchValue(n,t={}){n!=null&&(n.forEach((i,r)=>{this.at(r)&&this.at(r).patchValue(i,{onlySelf:!0,emitEvent:t.emitEvent})}),this.updateValueAndValidity(t))}reset(n=[],t={}){this._forEachChild((i,r)=>{i.reset(n[r],$(v({},t),{onlySelf:!0}))}),this._updatePristine(t,this),this._updateTouched(t,this),this.updateValueAndValidity(t),t?.emitEvent!==!1&&this._events.next(new Ko(this))}getRawValue(){return this.controls.map(n=>n.getRawValue())}clear(n={}){this.controls.length<1||(this._forEachChild(t=>t._registerOnCollectionChange(()=>{})),this.controls.splice(0),this.updateValueAndValidity({emitEvent:n.emitEvent}))}_adjustIndex(n){return n<0?n+this.length:n}_syncPendingControls(){let n=this.controls.reduce((t,i)=>i._syncPendingControls()?!0:t,!1);return n&&this.updateValueAndValidity({onlySelf:!0}),n}_forEachChild(n){this.controls.forEach((t,i)=>{n(t,i)})}_updateValue(){this.value=this.controls.filter(n=>n.enabled||this.disabled).map(n=>n.value)}_anyControls(n){return this.controls.some(t=>t.enabled&&n(t))}_setUpControls(){this._forEachChild(n=>this._registerControl(n))}_allControlsDisabled(){for(let n of this.controls)if(n.enabled)return!1;return this.controls.length>0||this.disabled}_registerControl(n){n.setParent(this),n._registerOnCollectionChange(this._onCollectionChange)}_find(n){return this.at(n)??null}};var tS=new _("");var mO={provide:qi,useExisting:en(()=>bg)},bg=(()=>{class e extends qi{_ngModelWarningConfig;_added=!1;viewModel;control;name=null;set isDisabled(t){}model;update=new te;static _ngModelWarningSentOnce=!1;_ngModelWarningSent=!1;constructor(t,i,r,o,a,s,l){super(l,s,o),this._ngModelWarningConfig=a,this._parent=t,this._setValidators(i),this._setAsyncValidators(r)}_setupWithForm(t,i){this.control=t,this.isCustomControlBased?this.setupCustomControl():(this.valueAccessor??=this.selectedValueAccessor,YR(t,this,i))}ngOnChanges(t){this._added||this._setUpControl(),tO(t,this.viewModel)&&(this.viewModel=this.model,this.formDirective.updateModel(this,this.model))}ngOnDestroy(){this.formDirective?.removeControl(this)}viewToModelUpdate(t){this.viewModel=t,this.update.emit(t)}get path(){return KR(this.name==null?this.name:this.name.toString(),this._parent)}get formDirective(){return this._parent?this._parent.formDirective:null}_setUpControl(){this.control=this.formDirective.addControl(this),this._added=!0}\u0275ngControlCreate(t){super.ngControlCreate(t)}\u0275ngControlUpdate(t){if(this.isCustomControlBased){if(!this.control){let i=this.formDirective?.getControl(this);if(!i)return;this.control=i}super.ngControlUpdate(t)}}static \u0275fac=function(i){return new(i||e)(he($n,13),he(lu,10),he(mg,10),he(P0,10),he(tS,8),he(Ue,8),he(ke,8))};static \u0275dir=M({type:e,selectors:[["","formControlName",""]],inputs:{name:[0,"formControlName","name"],isDisabled:[0,"disabled","isDisabled"],model:[0,"ngModel","model"]},outputs:{update:"ngModelChange"},standalone:!1,features:[je([mO,sO]),_e,Je,jp(null)]})}return e})();var nS=(()=>{class e{static \u0275fac=function(i){return new(i||e)};static \u0275mod=ge({type:e});static \u0275inj=fe({})}return e})();function O0(e){return!!e&&(e.asyncValidators!==void 0||e.validators!==void 0||e.updateOn!==void 0)}var iS=(()=>{class e{useNonNullable=!1;get nonNullable(){let t=new e;return t.useNonNullable=!0,t}group(t,i=null){let r=this._reduceControls(t),o={};return O0(i)?o=i:i!==null&&(o.validators=i.validator,o.asyncValidators=i.asyncValidator),new Wi(r,o)}record(t,i=null){let r=this._reduceControls(t);return new lg(r,i)}control(t,i,r){let o={};return this.useNonNullable?(O0(i)?o=i:(o.validators=i,o.asyncValidators=r),new Wo(t,$(v({},o),{nonNullable:!0}))):new Wo(t,i,r)}array(t,i,r){let o=t.map(a=>this._createControl(a));return new cg(o,i,r)}_reduceControls(t){let i={};return Object.keys(t).forEach(r=>{i[r]=this._createControl(t[r])}),i}_createControl(t){if(t instanceof Wo)return t;if(t instanceof Yo)return t;if(Array.isArray(t)){let i=t[0],r=t.length>1?t[1]:null,o=t.length>2?t[2]:null;return this.control(i,r,o)}else return this.control(t)}static \u0275fac=function(i){return new(i||e)};static \u0275prov=T({token:e,factory:e.\u0275fac})}return e})();var rS=(()=>{class e{static withConfig(t){return{ngModule:e,providers:[{provide:du,useValue:t.callSetDisabledState??uu}]}}static \u0275fac=function(i){return new(i||e)};static \u0275mod=ge({type:e});static \u0275inj=fe({imports:[nS]})}return e})(),oS=(()=>{class e{static withConfig(t){return{ngModule:e,providers:[{provide:tS,useValue:t.warnOnNgModelWithFormControl??"always"},{provide:du,useValue:t.callSetDisabledState??uu}]}}static \u0275fac=function(i){return new(i||e)};static \u0275mod=ge({type:e});static \u0275inj=fe({imports:[nS]})}return e})();var lS=Symbol("FIELD_TREE");var cS=Symbol("IS_ASYNC_VALIDATION_RESOURCE"),sS=class{reducer;create;brand;[cS];constructor(n,t){this.reducer=n,this.create=t}};function Gs(e){return typeof e=="function"&&e[lS]===!0}var dS=new _("");var uS=new _("MAT_INPUT_VALUE_ACCESSOR");var vg=class{_box;_destroyed=new k;_resizeSubject=new k;_resizeObserver;_elementObservables=new Map;constructor(n){this._box=n,typeof ResizeObserver<"u"&&(this._resizeObserver=new ResizeObserver(t=>this._resizeSubject.next(t)))}observe(n){return this._elementObservables.has(n)||this._elementObservables.set(n,new Y(t=>{let i=this._resizeSubject.subscribe(t);return this._resizeObserver?.observe(n,{box:this._box}),()=>{this._resizeObserver?.unobserve(n),i.unsubscribe(),this._elementObservables.delete(n)}}).pipe(z(t=>t.filter(i=>i.target===n)),Ae(t=>t.length>0),tm({bufferSize:1,refCount:!0}),Qe(this._destroyed))),this._elementObservables.get(n)}destroy(){this._destroyed.next(),this._destroyed.complete(),this._resizeSubject.complete(),this._elementObservables.clear()}},mS=(()=>{class e{_cleanupErrorListener;_observers=new Map;_ngZone=u(q);constructor(){typeof ResizeObserver<"u"}ngOnDestroy(){for(let[,t]of this._observers)t.destroy();this._observers.clear(),this._cleanupErrorListener?.()}observe(t,i){let r=i?.box||"content-box";return this._observers.has(r)||this._observers.set(r,new vg(r)),this._observers.get(r).observe(t)}static \u0275fac=function(i){return new(i||e)};static \u0275prov=T({token:e,factory:e.\u0275fac})}return e})();var jr=(()=>{class e{static \u0275fac=function(i){return new(i||e)};static \u0275dir=M({type:e,selectors:[["mat-label"]]})}return e})(),fO=new _("MatError");var yg=(()=>{class e{align="start";id=u(Nt).getId("mat-mdc-hint-");static \u0275fac=function(i){return new(i||e)};static \u0275dir=M({type:e,selectors:[["mat-hint"]],hostAttrs:[1,"mat-mdc-form-field-hint","mat-mdc-form-field-bottom-align"],hostVars:4,hostBindings:function(i,r){i&2&&(ln("id",r.id),Ee("align",null),Z("mat-mdc-form-field-hint-end",r.align==="end"))},inputs:{align:"align",id:"id"}})}return e})(),pO=new _("MatPrefix");var hO=new _("MatSuffix");var yS=new _("FloatingLabelParent"),fS=(()=>{class e{_elementRef=u(W);get floating(){return this._floating}set floating(t){this._floating=t,this.monitorResize&&this._handleResize()}_floating=!1;get monitorResize(){return this._monitorResize}set monitorResize(t){this._monitorResize=t,this._monitorResize?this._subscribeToResize():this._resizeSubscription.unsubscribe()}_monitorResize=!1;_resizeObserver=u(mS);_ngZone=u(q);_parent=u(yS);_resizeSubscription=new pe;ngOnDestroy(){this._resizeSubscription.unsubscribe()}getWidth(){return gO(this._elementRef.nativeElement)}get element(){return this._elementRef.nativeElement}_handleResize(){setTimeout(()=>this._parent._handleLabelResized())}_subscribeToResize(){this._resizeSubscription.unsubscribe(),this._ngZone.runOutsideAngular(()=>{this._resizeSubscription=this._resizeObserver.observe(this._elementRef.nativeElement,{box:"border-box"}).subscribe(()=>this._handleResize())})}static \u0275fac=function(i){return new(i||e)};static \u0275dir=M({type:e,selectors:[["label","matFormFieldFloatingLabel",""]],hostAttrs:[1,"mdc-floating-label","mat-mdc-floating-label"],hostVars:2,hostBindings:function(i,r){i&2&&Z("mdc-floating-label--float-above",r.floating)},inputs:{floating:"floating",monitorResize:"monitorResize"}})}return e})();function gO(e){let n=e;if(n.offsetParent!==null)return n.scrollWidth;let t=n.cloneNode(!0);t.style.setProperty("position","absolute"),t.style.setProperty("transform","translate(-9999px, -9999px)"),document.documentElement.appendChild(t);let i=t.scrollWidth;return t.remove(),i}var pS="mdc-line-ripple--active",hu="mdc-line-ripple--deactivating",hS=(()=>{class e{_elementRef=u(W);_cleanupTransitionEnd;constructor(){let t=u(q),i=u(Ue);t.runOutsideAngular(()=>{this._cleanupTransitionEnd=i.listen(this._elementRef.nativeElement,"transitionend",this._handleTransitionEnd)})}activate(){let t=this._elementRef.nativeElement.classList;t.remove(hu),t.add(pS)}deactivate(){this._elementRef.nativeElement.classList.add(hu)}_handleTransitionEnd=t=>{let i=this._elementRef.nativeElement.classList,r=i.contains(hu);t.propertyName==="opacity"&&r&&i.remove(pS,hu)};ngOnDestroy(){this._cleanupTransitionEnd()}static \u0275fac=function(i){return new(i||e)};static \u0275dir=M({type:e,selectors:[["div","matFormFieldLineRipple",""]],hostAttrs:[1,"mdc-line-ripple"]})}return e})(),gS=(()=>{class e{_elementRef=u(W);_ngZone=u(q);open=!1;_notch;ngAfterViewInit(){let t=this._elementRef.nativeElement,i=t.querySelector(".mdc-floating-label");i?(t.classList.add("mdc-notched-outline--upgraded"),typeof requestAnimationFrame=="function"&&(i.style.transitionDuration="0s",this._ngZone.runOutsideAngular(()=>{requestAnimationFrame(()=>i.style.transitionDuration="")}))):t.classList.add("mdc-notched-outline--no-label")}_setNotchWidth(t){let i=this._notch.nativeElement;!this.open||!t?i.style.width="":i.style.width=`calc(${t}px * var(--mat-mdc-form-field-floating-label-scale, 0.75) + 9px)`}_setMaxWidth(t){this._notch.nativeElement.style.setProperty("--mat-form-field-notch-max-width",`calc(100% - ${t}px)`)}static \u0275fac=function(i){return new(i||e)};static \u0275cmp=(function(){let t=["notch"];return j({type:e,selectors:[["div","matFormFieldNotchedOutline",""]],viewQuery:function(o,a){if(o&1&&Wt(t,5),o&2){let s;Q(s=X())&&(a._notch=s.first)}},hostAttrs:[1,"mdc-notched-outline"],hostVars:2,hostBindings:function(o,a){o&2&&Z("mdc-notched-outline--notched",a.open)},inputs:{open:[0,"matFormFieldNotchedOutlineOpen","open"]},ngContentSelectors:["*"],decls:5,vars:0,consts:[["notch",""],[1,"mat-mdc-notch-piece","mdc-notched-outline__leading"],[1,"mat-mdc-notch-piece","mdc-notched-outline__notch"],[1,"mat-mdc-notch-piece","mdc-notched-outline__trailing"]],template:function(o,a){o&1&&(Oe(),vt(0,"div",1),xe(1,"div",2,0),U(3),Ce(),vt(4,"div",3))},encapsulation:2})})()}return e})(),_g=(()=>{class e{id;ngField=null;ngControl=null;focused=!1;empty=!1;shouldLabelFloat=!1;required=!1;disabled=!1;errorState=!1;controlType;autofilled;userAriaDescribedBy;disableAutomaticLabeling;describedByIds;stateChanges=null;value;static \u0275fac=function(i){return new(i||e)};static \u0275dir=M({type:e})}return e})();var xg=new _("MatFormField"),bO=new _("MAT_FORM_FIELD_DEFAULT_OPTIONS"),bS="fill",vO="auto",vS="fixed",yO="translateY(-50%)",Zo=(()=>{class e{_elementRef=u(W);_changeDetectorRef=u($e);_platform=u(Ye);_idGenerator=u(Nt);_ngZone=u(q);_defaults=u(bO,{optional:!0});_currentDirection;_unwrapMaybeSignal(t){return $t(t)?t():t}_textField;_iconPrefixContainer;_textPrefixContainer;_iconSuffixContainer;_textSuffixContainer;_floatingLabel;_notchedOutline;_lineRipple;_iconPrefixContainerSignal=is("iconPrefixContainer");_textPrefixContainerSignal=is("textPrefixContainer");_iconSuffixContainerSignal=is("iconSuffixContainer");_textSuffixContainerSignal=is("textSuffixContainer");_prefixSuffixContainers=tt(()=>[this._iconPrefixContainerSignal(),this._textPrefixContainerSignal(),this._iconSuffixContainerSignal(),this._textSuffixContainerSignal()].map(t=>t?.nativeElement).filter(t=>t!==void 0));_formFieldControl;_prefixChildren;_suffixChildren;_errorChildren;_hintChildren;_labelChild=wx(jr);get hideRequiredMarker(){return this._hideRequiredMarker}set hideRequiredMarker(t){this._hideRequiredMarker=mn(t)}_hideRequiredMarker=!1;color="primary";get floatLabel(){return this._floatLabel||this._defaults?.floatLabel||vO}set floatLabel(t){t!==this._floatLabel&&(this._floatLabel=t,this._changeDetectorRef.markForCheck())}_floatLabel;get appearance(){return this._appearanceSignal()}set appearance(t){let i=t||this._defaults?.appearance||bS;this._appearanceSignal.set(i)}_appearanceSignal=A(bS);get subscriptSizing(){return this._subscriptSizing||this._defaults?.subscriptSizing||vS}set subscriptSizing(t){this._subscriptSizing=t||this._defaults?.subscriptSizing||vS}_subscriptSizing=null;get hintLabel(){return this._hintLabel}set hintLabel(t){this._hintLabel=t,this._processHints()}_hintLabel="";_hasIconPrefix=!1;_hasTextPrefix=!1;_hasIconSuffix=!1;_hasTextSuffix=!1;_labelId=this._idGenerator.getId("mat-mdc-form-field-label-");_hintLabelId=this._idGenerator.getId("mat-mdc-hint-");_describedByIds;get _control(){return this._explicitFormFieldControl||this._formFieldControl}set _control(t){this._explicitFormFieldControl=t}_destroyed=new k;_isFocused=null;_explicitFormFieldControl;_previousControl=null;_previousControlValidatorFn=null;_stateChanges;_valueChanges;_describedByChanges;_outlineLabelOffsetResizeObserver=null;_animationsDisabled=Lt();constructor(){let t=this._defaults,i=u(Ts);t&&(t.appearance&&(this.appearance=t.appearance),this._hideRequiredMarker=!!t?.hideRequiredMarker,t.color&&(this.color=t.color)),on(()=>this._currentDirection=i.valueSignal()),this._syncOutlineLabelOffset()}ngAfterViewInit(){this._updateFocusState(),this._animationsDisabled||this._ngZone.runOutsideAngular(()=>{setTimeout(()=>{this._elementRef.nativeElement.classList.add("mat-form-field-animations-enabled")},300)}),this._changeDetectorRef.detectChanges()}ngAfterContentInit(){this._assertFormFieldControl(),this._initializeSubscript(),this._initializePrefixAndSuffix()}ngAfterContentChecked(){this._assertFormFieldControl(),this._control!==this._previousControl&&(this._initializeControl(this._previousControl),this._control.ngControl&&this._control.ngControl.control&&(this._previousControlValidatorFn=Gs(this._control.ngField)?null:this._control.ngControl.control.validator),this._previousControl=this._control,this._changeDetectorRef.markForCheck()),this._control.ngControl&&this._control.ngControl.control&&!Gs(this._control.ngField)&&this._control.ngControl.control.validator!==this._previousControlValidatorFn&&this._changeDetectorRef.markForCheck()}ngOnDestroy(){this._outlineLabelOffsetResizeObserver?.disconnect(),this._stateChanges?.unsubscribe(),this._valueChanges?.unsubscribe(),this._describedByChanges?.unsubscribe(),this._destroyed.next(),this._destroyed.complete()}getLabelId=tt(()=>this._hasFloatingLabel()?this._labelId:null);getConnectedOverlayOrigin(){return this._textField||this._elementRef}_animateAndLockLabel(){this._hasFloatingLabel()&&(this.floatLabel="always")}_initializeControl(t){let i=this._control,r="mat-mdc-form-field-type-";t&&this._elementRef.nativeElement.classList.remove(r+t.controlType),i.controlType&&this._elementRef.nativeElement.classList.add(r+i.controlType),this._stateChanges?.unsubscribe(),this._stateChanges=i.stateChanges?.subscribe(()=>{this._updateFocusState(),this._changeDetectorRef.markForCheck()}),this._describedByChanges?.unsubscribe(),this._describedByChanges=i.stateChanges?.pipe(dt([void 0,void 0]),z(()=>[this._unwrapMaybeSignal(i.errorState),i.userAriaDescribedBy]),Ju(),Ae(([[o,a],[s,l]])=>o!==s||a!==l)).subscribe(()=>this._syncDescribedByIds()),this._valueChanges?.unsubscribe(),i.ngControl&&i.ngControl.valueChanges&&!Gs(i.ngField)&&(this._valueChanges=i.ngControl.valueChanges.pipe(Qe(this._destroyed)).subscribe(()=>this._changeDetectorRef.markForCheck()))}_checkPrefixAndSuffixTypes(){this._hasIconPrefix=!!this._prefixChildren.find(t=>!t._isText),this._hasTextPrefix=!!this._prefixChildren.find(t=>t._isText),this._hasIconSuffix=!!this._suffixChildren.find(t=>!t._isText),this._hasTextSuffix=!!this._suffixChildren.find(t=>t._isText)}_initializePrefixAndSuffix(){this._checkPrefixAndSuffixTypes(),ir(this._prefixChildren.changes,this._suffixChildren.changes).subscribe(()=>{this._checkPrefixAndSuffixTypes(),this._changeDetectorRef.markForCheck()})}_initializeSubscript(){this._hintChildren.changes.subscribe(()=>{this._processHints(),this._changeDetectorRef.markForCheck()}),this._errorChildren.changes.subscribe(()=>{this._syncDescribedByIds(),this._changeDetectorRef.markForCheck()}),this._validateHints(),this._syncDescribedByIds()}_assertFormFieldControl(){this._control}_updateFocusState(){let t=this._unwrapMaybeSignal(this._control.focused);t&&!this._isFocused?(this._isFocused=!0,this._lineRipple?.activate()):!t&&(this._isFocused||this._isFocused===null)&&(this._isFocused=!1,this._lineRipple?.deactivate()),this._elementRef.nativeElement.classList.toggle("mat-focused",t),this._textField?.nativeElement.classList.toggle("mdc-text-field--focused",t)}_syncOutlineLabelOffset(){Qp({earlyRead:()=>{if(this._appearanceSignal()!=="outline")return this._outlineLabelOffsetResizeObserver?.disconnect(),null;if(globalThis.ResizeObserver){this._outlineLabelOffsetResizeObserver||=new globalThis.ResizeObserver(()=>{this._writeOutlinedLabelStyles(this._getOutlinedLabelOffset())});for(let t of this._prefixSuffixContainers())this._outlineLabelOffsetResizeObserver.observe(t,{box:"border-box"})}return this._getOutlinedLabelOffset()},write:t=>this._writeOutlinedLabelStyles(t())})}_shouldAlwaysFloat(){return this.floatLabel==="always"}_hasOutline(){return this.appearance==="outline"}_forceDisplayInfixLabel(){return!this._platform.isBrowser&&this._prefixChildren.length&&!this._shouldLabelFloat()}_hasFloatingLabel=tt(()=>!!this._labelChild());_shouldLabelFloat(){return this._hasFloatingLabel()?this._shouldAlwaysFloat()||this._unwrapMaybeSignal(this._control.shouldLabelFloat):!1}_shouldForward(t){let i=this._control?.ngField||this._control?.ngControl;if(!i)return!1;if(Gs(i)){let r=i();return t==="valid"?r.valid():t==="dirty"?r.dirty():t==="touched"?r.touched():t==="pending"?r.pending():t==="untouched"?!r.touched():t==="pristine"?!r.dirty():t==="invalid"?!r.valid():!1}else{let r=i;return t==="valid"?r.valid:t==="dirty"?r.dirty:t==="touched"?r.touched:t==="pending"?r.pending:t==="untouched"?r.untouched:t==="pristine"?r.pristine:t==="invalid"?r.invalid:!1}}_getSubscriptMessageType(){return this._errorChildren&&this._errorChildren.length>0&&this._unwrapMaybeSignal(this._control.errorState)?"error":"hint"}_handleLabelResized(){this._refreshOutlineNotchWidth()}_refreshOutlineNotchWidth(){!this._hasOutline()||!this._floatingLabel||!this._shouldLabelFloat()?this._notchedOutline?._setNotchWidth(0):this._notchedOutline?._setNotchWidth(this._floatingLabel.getWidth())}_processHints(){this._validateHints(),this._syncDescribedByIds()}_validateHints(){this._hintChildren}_syncDescribedByIds(){if(this._control){let t=[];if(this._control.userAriaDescribedBy&&typeof this._control.userAriaDescribedBy=="string"&&t.push(...this._control.userAriaDescribedBy.split(" ")),this._getSubscriptMessageType()==="hint"){let o=this._hintChildren?this._hintChildren.find(s=>s.align==="start"):null,a=this._hintChildren?this._hintChildren.find(s=>s.align==="end"):null;o?t.push(o.id):this._hintLabel&&t.push(this._hintLabelId),a&&t.push(a.id)}else this._errorChildren&&t.push(...this._errorChildren.map(o=>o.id));let i=this._control.describedByIds,r;if(i){let o=this._describedByIds||t;r=t.concat(i.filter(a=>a&&!o.includes(a)))}else r=t;this._control.setDescribedByIds(r),this._describedByIds=t}}_getOutlinedLabelOffset(){if(!this._hasOutline()||!this._floatingLabel)return null;if(!this._iconPrefixContainer&&!this._textPrefixContainer)return["",null];if(!this._isAttachedToDom())return null;let t=this._iconPrefixContainer?.nativeElement,i=this._textPrefixContainer?.nativeElement,r=this._iconSuffixContainer?.nativeElement,o=this._textSuffixContainer?.nativeElement,a=t?.getBoundingClientRect().width??0,s=i?.getBoundingClientRect().width??0,l=r?.getBoundingClientRect().width??0,c=o?.getBoundingClientRect().width??0,d=this._currentDirection==="rtl"?"-1":"1",m=`${a+s}px`,f=`calc(${d} * (${m} + var(--mat-mdc-form-field-label-offset-x, 0px)))`,h=`var(--mat-mdc-form-field-label-transform, ${yO} translateX(${f}))`,g=a+s+l+c;return[h,g]}_writeOutlinedLabelStyles(t){if(t!==null){let[i,r]=t;this._floatingLabel&&(this._floatingLabel.element.style.transform=i),r!==null&&this._notchedOutline?._setMaxWidth(r)}}_isAttachedToDom(){let t=this._elementRef.nativeElement;if(t.getRootNode){let i=t.getRootNode();return i&&i!==t}return document.documentElement.contains(t)}static \u0275fac=function(i){return new(i||e)};static \u0275cmp=(function(){let t=["iconPrefixContainer"],i=["textPrefixContainer"],r=["iconSuffixContainer"],o=["textSuffixContainer"],a=["textField"],s=["*",[["mat-label"]],[["","matPrefix",""],["","matIconPrefix",""]],[["","matTextPrefix",""]],[["","matTextSuffix",""]],[["","matSuffix",""],["","matIconSuffix",""]],[["mat-error"],["","matError",""]],[["mat-hint",3,"align","end"]],[["mat-hint","align","end"]]],l=["*","mat-label","[matPrefix], [matIconPrefix]","[matTextPrefix]","[matTextSuffix]","[matSuffix], [matIconSuffix]","mat-error, [matError]","mat-hint:not([align='end'])","mat-hint[align='end']"];function c(ee,Se){ee&1&&He(0,"span",21)}function d(ee,Se){if(ee&1&&(b(0,"label",20),U(1,1),de(2,c,1,0,"span",21),y()),ee&2){let S=le(2);K("floating",S._shouldLabelFloat())("monitorResize",S._hasOutline())("id",S._labelId),Ee("for",S._control.disableAutomaticLabeling?null:S._control.id),C(2),ue(!S.hideRequiredMarker&&S._unwrapMaybeSignal(S._control.required)?2:-1)}}function m(ee,Se){if(ee&1&&de(0,d,3,5,"label",20),ee&2){let S=le();ue(S._hasFloatingLabel()?0:-1)}}function p(ee,Se){ee&1&&He(0,"div",7)}function f(ee,Se){}function h(ee,Se){if(ee&1&&It(0,f,0,0,"ng-template",13),ee&2){le(2);let S=yt(1);K("ngTemplateOutlet",S)}}function g(ee,Se){if(ee&1&&(b(0,"div",9),de(1,h,1,1,null,13),y()),ee&2){let S=le();K("matFormFieldNotchedOutlineOpen",S._shouldLabelFloat()),C(),ue(S._forceDisplayInfixLabel()?-1:1)}}function D(ee,Se){ee&1&&(b(0,"div",10,2),U(2,2),y())}function P(ee,Se){ee&1&&(b(0,"div",11,3),U(2,3),y())}function w(ee,Se){}function R(ee,Se){if(ee&1&&It(0,w,0,0,"ng-template",13),ee&2){le();let S=yt(1);K("ngTemplateOutlet",S)}}function I(ee,Se){ee&1&&(b(0,"div",14,4),U(2,4),y())}function O(ee,Se){ee&1&&(b(0,"div",15,5),U(2,5),y())}function Fe(ee,Se){ee&1&&He(0,"div",16)}function jt(ee,Se){ee&1&&(b(0,"div",18),U(1,6),y())}function Tt(ee,Se){if(ee&1&&(b(0,"mat-hint",22),x(1),y()),ee&2){let S=le(2);K("id",S._hintLabelId),C(),cn(S.hintLabel)}}function Vt(ee,Se){if(ee&1&&(b(0,"div",19),de(1,Tt,2,2,"mat-hint",22),U(2,7),He(3,"div",23),U(4,8),y()),ee&2){let S=le();C(),ue(S.hintLabel?1:-1)}}return j({type:e,selectors:[["mat-form-field"]],contentQueries:function(Se,S,Ie){if(Se&1&&(qc(Ie,S._labelChild,jr,5),rt(Ie,_g,5)(Ie,pO,5)(Ie,hO,5)(Ie,fO,5)(Ie,yg,5)),Se&2){Kc();let _t;Q(_t=X())&&(S._formFieldControl=_t.first),Q(_t=X())&&(S._prefixChildren=_t),Q(_t=X())&&(S._suffixChildren=_t),Q(_t=X())&&(S._errorChildren=_t),Q(_t=X())&&(S._hintChildren=_t)}},viewQuery:function(Se,S){if(Se&1&&(Wc(S._iconPrefixContainerSignal,t,5)(S._textPrefixContainerSignal,i,5)(S._iconSuffixContainerSignal,r,5)(S._textSuffixContainerSignal,o,5),Wt(a,5)(t,5)(i,5)(r,5)(o,5)(fS,5)(gS,5)(hS,5)),Se&2){Kc(4);let Ie;Q(Ie=X())&&(S._textField=Ie.first),Q(Ie=X())&&(S._iconPrefixContainer=Ie.first),Q(Ie=X())&&(S._textPrefixContainer=Ie.first),Q(Ie=X())&&(S._iconSuffixContainer=Ie.first),Q(Ie=X())&&(S._textSuffixContainer=Ie.first),Q(Ie=X())&&(S._floatingLabel=Ie.first),Q(Ie=X())&&(S._notchedOutline=Ie.first),Q(Ie=X())&&(S._lineRipple=Ie.first)}},hostAttrs:[1,"mat-mdc-form-field"],hostVars:38,hostBindings:function(Se,S){Se&2&&Z("mat-mdc-form-field-label-always-float",S._shouldAlwaysFloat())("mat-mdc-form-field-has-icon-prefix",S._hasIconPrefix)("mat-mdc-form-field-has-icon-suffix",S._hasIconSuffix)("mat-form-field-invalid",S._unwrapMaybeSignal(S._control.errorState))("mat-form-field-disabled",S._unwrapMaybeSignal(S._control.disabled))("mat-form-field-autofilled",S._unwrapMaybeSignal(S._control.autofilled))("mat-form-field-appearance-fill",S.appearance=="fill")("mat-form-field-appearance-outline",S.appearance=="outline")("mat-form-field-hide-placeholder",S._hasFloatingLabel()&&!S._shouldLabelFloat())("mat-primary",S.color!=="accent"&&S.color!=="warn")("mat-accent",S.color==="accent")("mat-warn",S.color==="warn")("ng-untouched",S._shouldForward("untouched"))("ng-touched",S._shouldForward("touched"))("ng-pristine",S._shouldForward("pristine"))("ng-dirty",S._shouldForward("dirty"))("ng-valid",S._shouldForward("valid"))("ng-invalid",S._shouldForward("invalid"))("ng-pending",S._shouldForward("pending"))},inputs:{hideRequiredMarker:"hideRequiredMarker",color:"color",floatLabel:"floatLabel",appearance:"appearance",subscriptSizing:"subscriptSizing",hintLabel:"hintLabel"},exportAs:["matFormField"],features:[je([{provide:xg,useExisting:e},{provide:yS,useExisting:e}])],ngContentSelectors:l,decls:18,vars:21,consts:[["labelTemplate",""],["textField",""],["iconPrefixContainer",""],["textPrefixContainer",""],["textSuffixContainer",""],["iconSuffixContainer",""],[1,"mat-mdc-text-field-wrapper","mdc-text-field",3,"click"],[1,"mat-mdc-form-field-focus-overlay"],[1,"mat-mdc-form-field-flex"],["matFormFieldNotchedOutline","",3,"matFormFieldNotchedOutlineOpen"],[1,"mat-mdc-form-field-icon-prefix"],[1,"mat-mdc-form-field-text-prefix"],[1,"mat-mdc-form-field-infix"],[3,"ngTemplateOutlet"],[1,"mat-mdc-form-field-text-suffix"],[1,"mat-mdc-form-field-icon-suffix"],["matFormFieldLineRipple",""],["aria-atomic","true","aria-live","polite",1,"mat-mdc-form-field-subscript-wrapper","mat-mdc-form-field-bottom-align"],[1,"mat-mdc-form-field-error-wrapper"],[1,"mat-mdc-form-field-hint-wrapper"],["matFormFieldFloatingLabel","",3,"floating","monitorResize","id"],["aria-hidden","true",1,"mat-mdc-form-field-required-marker","mdc-floating-label--required"],[3,"id"],[1,"mat-mdc-form-field-hint-spacer"]],template:function(Se,S){if(Se&1&&(Oe(s),It(0,m,1,1,"ng-template",null,0,Cr),b(2,"div",6,1),be("click",function(_t){return S._control.onContainerClick(_t)}),de(4,p,1,0,"div",7),b(5,"div",8),de(6,g,2,2,"div",9),de(7,D,3,0,"div",10),de(8,P,3,0,"div",11),b(9,"div",12),de(10,R,1,1,null,13),U(11),y(),de(12,I,3,0,"div",14),de(13,O,3,0,"div",15),y(),de(14,Fe,1,0,"div",16),y(),b(15,"div",17),de(16,jt,2,0,"div",18)(17,Vt,5,1,"div",19),y()),Se&2){let Ie,_t=S._unwrapMaybeSignal(S._control.disabled);C(2),Z("mdc-text-field--filled",!S._hasOutline())("mdc-text-field--outlined",S._hasOutline())("mdc-text-field--no-label",!S._hasFloatingLabel())("mdc-text-field--disabled",_t)("mdc-text-field--invalid",S._unwrapMaybeSignal(S._control.errorState)),C(2),ue(!S._hasOutline()&&!_t?4:-1),C(2),ue(S._hasOutline()?6:-1),C(),ue(S._hasIconPrefix?7:-1),C(),ue(S._hasTextPrefix?8:-1),C(2),ue(!S._hasOutline()||S._forceDisplayInfixLabel()?10:-1),C(2),ue(S._hasTextSuffix?12:-1),C(),ue(S._hasIconSuffix?13:-1),C(),ue(S._hasOutline()?-1:14),C(),Z("mat-mdc-form-field-subscript-dynamic-size",S.subscriptSizing==="dynamic");let JS=S._getSubscriptMessageType();C(),ue((Ie=JS)==="error"?16:Ie==="hint"?17:-1)}},dependencies:[fS,gS,Io,hS,yg],styles:[`.mdc-text-field {
  display: inline-flex;
  align-items: baseline;
  padding: 0 16px;
  position: relative;
  box-sizing: border-box;
  overflow: hidden;
  will-change: opacity, transform, color;
  border-top-left-radius: 4px;
  border-top-right-radius: 4px;
  border-bottom-right-radius: 0;
  border-bottom-left-radius: 0;
}

.mdc-text-field__input {
  width: 100%;
  min-width: 0;
  border: none;
  border-radius: 0;
  background: none;
  padding: 0;
  -moz-appearance: none;
  -webkit-appearance: none;
  height: 28px;
}
.mdc-text-field__input::-webkit-calendar-picker-indicator, .mdc-text-field__input::-webkit-search-cancel-button {
  display: none;
}
.mdc-text-field__input::-ms-clear {
  display: none;
}
.mdc-text-field__input:focus {
  outline: none;
}
.mdc-text-field__input:invalid {
  box-shadow: none;
}
.mdc-text-field__input::placeholder {
  opacity: 0;
}
.mdc-text-field__input::-moz-placeholder {
  opacity: 0;
}
.mdc-text-field__input::-webkit-input-placeholder {
  opacity: 0;
}
.mdc-text-field__input:-ms-input-placeholder {
  opacity: 0;
}
.mdc-text-field--no-label .mdc-text-field__input::placeholder, .mdc-text-field--focused .mdc-text-field__input::placeholder {
  opacity: 1;
}
.mdc-text-field--no-label .mdc-text-field__input::-moz-placeholder, .mdc-text-field--focused .mdc-text-field__input::-moz-placeholder {
  opacity: 1;
}
.mdc-text-field--no-label .mdc-text-field__input::-webkit-input-placeholder, .mdc-text-field--focused .mdc-text-field__input::-webkit-input-placeholder {
  opacity: 1;
}
.mdc-text-field--no-label .mdc-text-field__input:-ms-input-placeholder, .mdc-text-field--focused .mdc-text-field__input:-ms-input-placeholder {
  opacity: 1;
}
.mdc-text-field--%NS%disabled:not(.mdc-text-field--no-label) .mdc-text-field__input.mat-mdc-input-disabled-interactive::placeholder {
  opacity: 0;
}
.mdc-text-field--%NS%disabled:not(.mdc-text-field--no-label) .mdc-text-field__input.mat-mdc-input-disabled-interactive::-moz-placeholder {
  opacity: 0;
}
.mdc-text-field--%NS%disabled:not(.mdc-text-field--no-label) .mdc-text-field__input.mat-mdc-input-disabled-interactive::-webkit-input-placeholder {
  opacity: 0;
}
.mdc-text-field--%NS%disabled:not(.mdc-text-field--no-label) .mdc-text-field__input.mat-mdc-input-disabled-interactive:-ms-input-placeholder {
  opacity: 0;
}
.mdc-text-field--outlined .mdc-text-field__input, .mdc-text-field--filled.mdc-text-field--no-label .mdc-text-field__input {
  height: 100%;
}
.mdc-text-field--outlined .mdc-text-field__input {
  display: flex;
  border: none !important;
  background-color: transparent;
}
.mdc-text-field--disabled .mdc-text-field__input {
  pointer-events: auto;
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled) .mdc-text-field__input {
  color: var(--%NS%mat-form-field-filled-input-text-color, var(--%NS%mat-sys-on-surface));
  caret-color: var(--%NS%mat-form-field-filled-caret-color, var(--%NS%mat-sys-primary));
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled) .mdc-text-field__input::placeholder {
  color: var(--%NS%mat-form-field-filled-input-text-placeholder-color, var(--%NS%mat-sys-on-surface-variant));
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled) .mdc-text-field__input::-moz-placeholder {
  color: var(--%NS%mat-form-field-filled-input-text-placeholder-color, var(--%NS%mat-sys-on-surface-variant));
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled) .mdc-text-field__input::-webkit-input-placeholder {
  color: var(--%NS%mat-form-field-filled-input-text-placeholder-color, var(--%NS%mat-sys-on-surface-variant));
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled) .mdc-text-field__input:-ms-input-placeholder {
  color: var(--%NS%mat-form-field-filled-input-text-placeholder-color, var(--%NS%mat-sys-on-surface-variant));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled) .mdc-text-field__input {
  color: var(--%NS%mat-form-field-outlined-input-text-color, var(--%NS%mat-sys-on-surface));
  caret-color: var(--%NS%mat-form-field-outlined-caret-color, var(--%NS%mat-sys-primary));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled) .mdc-text-field__input::placeholder {
  color: var(--%NS%mat-form-field-outlined-input-text-placeholder-color, var(--%NS%mat-sys-on-surface-variant));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled) .mdc-text-field__input::-moz-placeholder {
  color: var(--%NS%mat-form-field-outlined-input-text-placeholder-color, var(--%NS%mat-sys-on-surface-variant));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled) .mdc-text-field__input::-webkit-input-placeholder {
  color: var(--%NS%mat-form-field-outlined-input-text-placeholder-color, var(--%NS%mat-sys-on-surface-variant));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled) .mdc-text-field__input:-ms-input-placeholder {
  color: var(--%NS%mat-form-field-outlined-input-text-placeholder-color, var(--%NS%mat-sys-on-surface-variant));
}
.mdc-text-field--filled.mdc-text-field--%NS%invalid:not(.mdc-text-field--disabled) .mdc-text-field__input {
  caret-color: var(--%NS%mat-form-field-filled-error-caret-color, var(--%NS%mat-sys-error));
}
.mdc-text-field--outlined.mdc-text-field--%NS%invalid:not(.mdc-text-field--disabled) .mdc-text-field__input {
  caret-color: var(--%NS%mat-form-field-outlined-error-caret-color, var(--%NS%mat-sys-error));
}
.mdc-text-field--filled.mdc-text-field--disabled .mdc-text-field__input {
  color: var(--%NS%mat-form-field-filled-disabled-input-text-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}
.mdc-text-field--outlined.mdc-text-field--disabled .mdc-text-field__input {
  color: var(--%NS%mat-form-field-outlined-disabled-input-text-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}
@media (forced-colors: active) {
  .mdc-text-field--disabled .mdc-text-field__input {
    background-color: Window;
  }
}

.mdc-text-field--filled {
  height: 56px;
  border-bottom-right-radius: 0;
  border-bottom-left-radius: 0;
  border-top-left-radius: var(--%NS%mat-form-field-filled-container-shape, var(--%NS%mat-sys-corner-extra-small));
  border-top-right-radius: var(--%NS%mat-form-field-filled-container-shape, var(--%NS%mat-sys-corner-extra-small));
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled) {
  background-color: var(--%NS%mat-form-field-filled-container-color, var(--%NS%mat-sys-surface-variant));
}
.mdc-text-field--filled.mdc-text-field--disabled {
  background-color: var(--%NS%mat-form-field-filled-disabled-container-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 4%, transparent));
}

.mdc-text-field--outlined {
  height: 56px;
  overflow: visible;
  padding-right: max(16px, var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small)));
  padding-left: max(16px, var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small)) + 4px);
}
[dir=rtl] .mdc-text-field--outlined {
  padding-right: max(16px, var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small)) + 4px);
  padding-left: max(16px, var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small)));
}

.mdc-floating-label {
  position: absolute;
  left: 0;
  transform-origin: left top;
  line-height: 1.15rem;
  text-align: left;
  text-overflow: ellipsis;
  white-space: nowrap;
  cursor: text;
  overflow: hidden;
  will-change: transform;
}
[dir=rtl] .mdc-floating-label {
  right: 0;
  left: auto;
  transform-origin: right top;
  text-align: right;
}
.mdc-text-field .mdc-floating-label {
  top: 50%;
  transform: translateY(-50%);
  pointer-events: none;
}
.mdc-notched-outline .mdc-floating-label {
  display: inline-block;
  position: relative;
  max-width: 100%;
}
.mdc-text-field--outlined .mdc-floating-label {
  left: 4px;
  right: auto;
}
[dir=rtl] .mdc-text-field--outlined .mdc-floating-label {
  left: auto;
  right: 4px;
}
.mdc-text-field--filled .mdc-floating-label {
  left: 16px;
  right: auto;
}
[dir=rtl] .mdc-text-field--filled .mdc-floating-label {
  left: auto;
  right: 16px;
}
.mdc-text-field--disabled .mdc-floating-label {
  cursor: default;
}
@media (forced-colors: active) {
  .mdc-text-field--disabled .mdc-floating-label {
    z-index: 1;
  }
}
.mdc-text-field--filled.mdc-text-field--no-label .mdc-floating-label {
  display: none;
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled) .mdc-floating-label {
  color: var(--%NS%mat-form-field-filled-label-text-color, var(--%NS%mat-sys-on-surface-variant));
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled).mdc-text-field--focused .mdc-floating-label {
  color: var(--%NS%mat-form-field-filled-focus-label-text-color, var(--%NS%mat-sys-primary));
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled):not(.mdc-text-field--focused):hover .mdc-floating-label {
  color: var(--%NS%mat-form-field-filled-hover-label-text-color, var(--%NS%mat-sys-on-surface-variant));
}
.mdc-text-field--filled.mdc-text-field--disabled .mdc-floating-label {
  color: var(--%NS%mat-form-field-filled-disabled-label-text-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled).mdc-text-field--invalid .mdc-floating-label {
  color: var(--%NS%mat-form-field-filled-error-label-text-color, var(--%NS%mat-sys-error));
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled).mdc-text-field--invalid.mdc-text-field--focused .mdc-floating-label {
  color: var(--%NS%mat-form-field-filled-error-focus-label-text-color, var(--%NS%mat-sys-error));
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled).mdc-text-field--%NS%invalid:not(.mdc-text-field--disabled):hover .mdc-floating-label {
  color: var(--%NS%mat-form-field-filled-error-hover-label-text-color, var(--%NS%mat-sys-on-error-container));
}
.mdc-text-field--filled .mdc-floating-label {
  font-family: var(--%NS%mat-form-field-filled-label-text-font, var(--%NS%mat-sys-body-large-font));
  font-size: var(--%NS%mat-form-field-filled-label-text-size, var(--%NS%mat-sys-body-large-size));
  font-weight: var(--%NS%mat-form-field-filled-label-text-weight, var(--%NS%mat-sys-body-large-weight));
  letter-spacing: var(--%NS%mat-form-field-filled-label-text-tracking, var(--%NS%mat-sys-body-large-tracking));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled) .mdc-floating-label {
  color: var(--%NS%mat-form-field-outlined-label-text-color, var(--%NS%mat-sys-on-surface-variant));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled).mdc-text-field--focused .mdc-floating-label {
  color: var(--%NS%mat-form-field-outlined-focus-label-text-color, var(--%NS%mat-sys-primary));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled):not(.mdc-text-field--focused):hover .mdc-floating-label {
  color: var(--%NS%mat-form-field-outlined-hover-label-text-color, var(--%NS%mat-sys-on-surface));
}
.mdc-text-field--outlined.mdc-text-field--disabled .mdc-floating-label {
  color: var(--%NS%mat-form-field-outlined-disabled-label-text-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled).mdc-text-field--invalid .mdc-floating-label {
  color: var(--%NS%mat-form-field-outlined-error-label-text-color, var(--%NS%mat-sys-error));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled).mdc-text-field--invalid.mdc-text-field--focused .mdc-floating-label {
  color: var(--%NS%mat-form-field-outlined-error-focus-label-text-color, var(--%NS%mat-sys-error));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled).mdc-text-field--%NS%invalid:not(.mdc-text-field--disabled):hover .mdc-floating-label {
  color: var(--%NS%mat-form-field-outlined-error-hover-label-text-color, var(--%NS%mat-sys-on-error-container));
}
.mdc-text-field--outlined .mdc-floating-label {
  font-family: var(--%NS%mat-form-field-outlined-label-text-font, var(--%NS%mat-sys-body-large-font));
  font-size: var(--%NS%mat-form-field-outlined-label-text-size, var(--%NS%mat-sys-body-large-size));
  font-weight: var(--%NS%mat-form-field-outlined-label-text-weight, var(--%NS%mat-sys-body-large-weight));
  letter-spacing: var(--%NS%mat-form-field-outlined-label-text-tracking, var(--%NS%mat-sys-body-large-tracking));
}

.mdc-floating-label--float-above {
  cursor: auto;
  transform: translateY(-106%) scale(0.75);
}
.mdc-text-field--filled .mdc-floating-label--float-above {
  transform: translateY(-106%) scale(0.75);
}
.mdc-text-field--outlined .mdc-floating-label--float-above {
  transform: translateY(-37.25px) scale(1);
  font-size: 0.75rem;
}
.mdc-notched-outline .mdc-floating-label--float-above {
  text-overflow: clip;
}
.mdc-notched-outline--upgraded .mdc-floating-label--float-above {
  max-width: 133.3333333333%;
}
.mdc-text-field--outlined.mdc-notched-outline--upgraded .mdc-floating-label--float-above, .mdc-text-field--outlined .mdc-notched-outline--upgraded .mdc-floating-label--float-above {
  transform: translateY(-34.75px) scale(0.75);
}
.mdc-text-field--outlined.mdc-notched-outline--upgraded .mdc-floating-label--float-above, .mdc-text-field--outlined .mdc-notched-outline--upgraded .mdc-floating-label--float-above {
  font-size: 1rem;
}

.mdc-floating-label--%NS%required:not(.mdc-floating-label--hide-required-marker)::after {
  margin-left: 1px;
  margin-right: 0;
  content: "*";
}
[dir=rtl] .mdc-floating-label--%NS%required:not(.mdc-floating-label--hide-required-marker)::after {
  margin-left: 0;
  margin-right: 1px;
}

.mdc-notched-outline {
  display: flex;
  position: absolute;
  top: 0;
  right: 0;
  left: 0;
  box-sizing: border-box;
  width: 100%;
  max-width: 100%;
  height: 100%;
  text-align: left;
  pointer-events: none;
}
[dir=rtl] .mdc-notched-outline {
  text-align: right;
}
.mdc-text-field--outlined .mdc-notched-outline {
  z-index: 1;
}

.mat-mdc-notch-piece {
  box-sizing: border-box;
  height: 100%;
  pointer-events: none;
  border: none;
  border-top: 1px solid;
  border-bottom: 1px solid;
}
.mdc-text-field--focused .mat-mdc-notch-piece {
  border-width: 2px;
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled) .mat-mdc-notch-piece {
  border-color: var(--%NS%mat-form-field-outlined-outline-color, var(--%NS%mat-sys-outline));
  border-width: var(--%NS%mat-form-field-outlined-outline-width, 1px);
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled):not(.mdc-text-field--focused):hover .mat-mdc-notch-piece {
  border-color: var(--%NS%mat-form-field-outlined-hover-outline-color, var(--%NS%mat-sys-on-surface));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled).mdc-text-field--focused .mat-mdc-notch-piece {
  border-color: var(--%NS%mat-form-field-outlined-focus-outline-color, var(--%NS%mat-sys-primary));
}
.mdc-text-field--outlined.mdc-text-field--disabled .mat-mdc-notch-piece {
  border-color: var(--%NS%mat-form-field-outlined-disabled-outline-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 12%, transparent));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled).mdc-text-field--invalid .mat-mdc-notch-piece {
  border-color: var(--%NS%mat-form-field-outlined-error-outline-color, var(--%NS%mat-sys-error));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled).mdc-text-field--%NS%invalid:not(.mdc-text-field--focused):hover .mdc-notched-outline .mat-mdc-notch-piece {
  border-color: var(--%NS%mat-form-field-outlined-error-hover-outline-color, var(--%NS%mat-sys-on-error-container));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled).mdc-text-field--invalid.mdc-text-field--focused .mat-mdc-notch-piece {
  border-color: var(--%NS%mat-form-field-outlined-error-focus-outline-color, var(--%NS%mat-sys-error));
}
.mdc-text-field--%NS%outlined:not(.mdc-text-field--disabled).mdc-text-field--focused .mdc-notched-outline .mat-mdc-notch-piece {
  border-width: var(--%NS%mat-form-field-outlined-focus-outline-width, 2px);
}

.mdc-notched-outline__leading {
  border-left: 1px solid;
  border-right: none;
  border-top-right-radius: 0;
  border-bottom-right-radius: 0;
  border-top-left-radius: var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small));
  border-bottom-left-radius: var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small));
}
.mdc-text-field--outlined .mdc-notched-outline .mdc-notched-outline__leading {
  width: max(12px, var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small)));
}
[dir=rtl] .mdc-notched-outline__leading {
  border-left: none;
  border-right: 1px solid;
  border-bottom-left-radius: 0;
  border-top-left-radius: 0;
  border-top-right-radius: var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small));
  border-bottom-right-radius: var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small));
}

.mdc-notched-outline__trailing {
  flex-grow: 1;
  border-left: none;
  border-right: 1px solid;
  border-top-left-radius: 0;
  border-bottom-left-radius: 0;
  border-top-right-radius: var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small));
  border-bottom-right-radius: var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small));
}
[dir=rtl] .mdc-notched-outline__trailing {
  border-left: 1px solid;
  border-right: none;
  border-top-right-radius: 0;
  border-bottom-right-radius: 0;
  border-top-left-radius: var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small));
  border-bottom-left-radius: var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small));
}

.mdc-notched-outline__notch {
  flex: 0 0 auto;
  width: auto;
}
.mdc-text-field--outlined .mdc-notched-outline .mdc-notched-outline__notch {
  max-width: min(var(--%NS%mat-form-field-notch-max-width, 100%), calc(100% - max(12px, var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small))) * 2));
}
.mdc-text-field--outlined .mdc-notched-outline--notched .mdc-notched-outline__notch {
  max-width: min(100%, calc(100% - max(12px, var(--%NS%mat-form-field-outlined-container-shape, var(--%NS%mat-sys-corner-extra-small))) * 2));
}
.mdc-text-field--outlined .mdc-notched-outline--notched .mdc-notched-outline__notch {
  padding-top: 1px;
}
.mdc-text-field--focused.mdc-text-field--outlined .mdc-notched-outline--notched .mdc-notched-outline__notch {
  padding-top: 2px;
}
.mdc-notched-outline--notched .mdc-notched-outline__notch {
  padding-left: 0;
  padding-right: 8px;
  border-top: none;
}
[dir=rtl] .mdc-notched-outline--notched .mdc-notched-outline__notch {
  padding-left: 8px;
  padding-right: 0;
}
.mdc-notched-outline--no-label .mdc-notched-outline__notch {
  display: none;
}

.mdc-line-ripple::before, .mdc-line-ripple::after {
  position: absolute;
  bottom: 0;
  left: 0;
  width: 100%;
  border-bottom-style: solid;
  content: "";
}
.mdc-line-ripple::before {
  z-index: 1;
  border-bottom-width: var(--%NS%mat-form-field-filled-active-indicator-height, 1px);
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled) .mdc-line-ripple::before {
  border-bottom-color: var(--%NS%mat-form-field-filled-active-indicator-color, var(--%NS%mat-sys-on-surface-variant));
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled):not(.mdc-text-field--focused):hover .mdc-line-ripple::before {
  border-bottom-color: var(--%NS%mat-form-field-filled-hover-active-indicator-color, var(--%NS%mat-sys-on-surface));
}
.mdc-text-field--filled.mdc-text-field--disabled .mdc-line-ripple::before {
  border-bottom-color: var(--%NS%mat-form-field-filled-disabled-active-indicator-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled).mdc-text-field--invalid .mdc-line-ripple::before {
  border-bottom-color: var(--%NS%mat-form-field-filled-error-active-indicator-color, var(--%NS%mat-sys-error));
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled).mdc-text-field--%NS%invalid:not(.mdc-text-field--focused):hover .mdc-line-ripple::before {
  border-bottom-color: var(--%NS%mat-form-field-filled-error-hover-active-indicator-color, var(--%NS%mat-sys-on-error-container));
}
.mdc-line-ripple::after {
  transform: scaleX(0);
  opacity: 0;
  z-index: 2;
}
.mdc-text-field--filled .mdc-line-ripple::after {
  border-bottom-width: var(--%NS%mat-form-field-filled-focus-active-indicator-height, 2px);
}
.mdc-text-field--%NS%filled:not(.mdc-text-field--disabled) .mdc-line-ripple::after {
  border-bottom-color: var(--%NS%mat-form-field-filled-focus-active-indicator-color, var(--%NS%mat-sys-primary));
}
.mdc-text-field--filled.mdc-text-field--%NS%invalid:not(.mdc-text-field--disabled) .mdc-line-ripple::after {
  border-bottom-color: var(--%NS%mat-form-field-filled-error-focus-active-indicator-color, var(--%NS%mat-sys-error));
}

.mdc-line-ripple--%NS%active::after {
  transform: scaleX(1);
  opacity: 1;
}

.mdc-line-ripple--%NS%deactivating::after {
  opacity: 0;
}

.mdc-text-field--disabled {
  pointer-events: none;
}

.mat-mdc-form-field-textarea-control {
  vertical-align: middle;
  resize: vertical;
  box-sizing: border-box;
  height: auto;
  margin: 0;
  padding: 0;
  border: none;
  overflow: auto;
}

.mat-mdc-form-field-input-control.mat-mdc-form-field-input-control {
  -moz-osx-font-smoothing: grayscale;
  -webkit-font-smoothing: antialiased;
  font: inherit;
  letter-spacing: inherit;
  text-decoration: inherit;
  text-transform: inherit;
  border: none;
}

.mat-mdc-form-field .mat-mdc-floating-label.mdc-floating-label {
  -moz-osx-font-smoothing: grayscale;
  -webkit-font-smoothing: antialiased;
  line-height: normal;
  pointer-events: all;
  will-change: auto;
}

.mat-mdc-form-field:not(.mat-form-field-disabled) .mat-mdc-floating-label.mdc-floating-label {
  cursor: inherit;
}

.mdc-text-field--%NS%no-label:not(.mdc-text-field--textarea) .mat-mdc-form-field-input-control.mdc-text-field__input,
.mat-mdc-text-field-wrapper .mat-mdc-form-field-input-control {
  height: auto;
}

.mat-mdc-text-field-wrapper .mat-mdc-form-field-input-control.mdc-text-field__input[type=color] {
  height: 23px;
}

.mat-mdc-text-field-wrapper {
  height: auto;
  flex: auto;
  will-change: auto;
}

.mat-mdc-form-field-has-icon-prefix .mat-mdc-text-field-wrapper {
  padding-left: 0;
  --%NS%mat-mdc-form-field-label-offset-x: -16px;
}

.mat-mdc-form-field-has-icon-suffix .mat-mdc-text-field-wrapper {
  padding-right: 0;
}

[dir=rtl] .mat-mdc-text-field-wrapper {
  padding-left: 16px;
  padding-right: 16px;
}
[dir=rtl] .mat-mdc-form-field-has-icon-suffix .mat-mdc-text-field-wrapper {
  padding-left: 0;
}
[dir=rtl] .mat-mdc-form-field-has-icon-prefix .mat-mdc-text-field-wrapper {
  padding-right: 0;
}

.mat-form-field-disabled .mdc-text-field__input::placeholder {
  color: var(--%NS%mat-form-field-disabled-input-text-placeholder-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}
.mat-form-field-disabled .mdc-text-field__input::-moz-placeholder {
  color: var(--%NS%mat-form-field-disabled-input-text-placeholder-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}
.mat-form-field-disabled .mdc-text-field__input::-webkit-input-placeholder {
  color: var(--%NS%mat-form-field-disabled-input-text-placeholder-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}
.mat-form-field-disabled .mdc-text-field__input:-ms-input-placeholder {
  color: var(--%NS%mat-form-field-disabled-input-text-placeholder-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}

.mat-mdc-form-field-label-always-float .mdc-text-field__input::placeholder {
  transition-delay: 40ms;
  transition-duration: 110ms;
  opacity: 1;
}

.mat-mdc-text-field-wrapper .mat-mdc-form-field-infix .mat-mdc-floating-label {
  left: auto;
  right: auto;
}

.mat-mdc-text-field-wrapper.mdc-text-field--outlined .mdc-text-field__input {
  display: inline-block;
}

.mat-mdc-form-field .mat-mdc-text-field-wrapper.mdc-text-field .mdc-notched-outline__notch {
  padding-top: 0;
}

.mat-mdc-form-field.mat-mdc-form-field.mat-mdc-form-field.mat-mdc-form-field.mat-mdc-form-field.mat-mdc-form-field .mdc-notched-outline__notch {
  border-left: 1px solid transparent;
}

[dir=rtl] .mat-mdc-form-field.mat-mdc-form-field.mat-mdc-form-field.mat-mdc-form-field.mat-mdc-form-field.mat-mdc-form-field .mdc-notched-outline__notch {
  border-left: none;
  border-right: 1px solid transparent;
}

.mat-mdc-form-field-infix {
  min-height: var(--%NS%mat-form-field-container-height, 56px);
  padding-top: var(--%NS%mat-form-field-filled-with-label-container-padding-top, 24px);
  padding-bottom: var(--%NS%mat-form-field-filled-with-label-container-padding-bottom, 8px);
}
.mdc-text-field--outlined .mat-mdc-form-field-infix, .mdc-text-field--no-label .mat-mdc-form-field-infix {
  padding-top: var(--%NS%mat-form-field-container-vertical-padding, 16px);
  padding-bottom: var(--%NS%mat-form-field-container-vertical-padding, 16px);
}

.mat-mdc-text-field-wrapper .mat-mdc-form-field-flex .mat-mdc-floating-label {
  top: calc(var(--%NS%mat-form-field-container-height, 56px) / 2);
}

.mdc-text-field--filled .mat-mdc-floating-label {
  display: var(--%NS%mat-form-field-filled-label-display, block);
}

.mat-mdc-text-field-wrapper.mdc-text-field--outlined .mdc-notched-outline--upgraded .mdc-floating-label--float-above {
  --%NS%mat-mdc-form-field-label-transform: translateY(calc(calc(6.75px + var(--%NS%mat-form-field-container-height, 56px) / 2) * -1))
    scale(var(--%NS%mat-mdc-form-field-floating-label-scale, 0.75));
  transform: var(--%NS%mat-mdc-form-field-label-transform);
}

@keyframes _mat-form-field-subscript-animation {
  from {
    opacity: 0;
    transform: translateY(-5px);
  }
  to {
    opacity: 1;
    transform: translateY(0);
  }
}
.mat-mdc-form-field-subscript-wrapper {
  box-sizing: border-box;
  width: 100%;
  position: relative;
}

.mat-mdc-form-field-hint-wrapper,
.mat-mdc-form-field-error-wrapper {
  position: absolute;
  top: 0;
  left: 0;
  right: 0;
  padding: 0 16px;
  opacity: 1;
  transform: translateY(0);
  animation: _mat-form-field-subscript-animation 0ms cubic-bezier(0.55, 0, 0.55, 0.2);
}

.mat-mdc-form-field-subscript-dynamic-size .mat-mdc-form-field-hint-wrapper,
.mat-mdc-form-field-subscript-dynamic-size .mat-mdc-form-field-error-wrapper {
  position: static;
}

.mat-mdc-form-field-bottom-align::before {
  content: "";
  display: inline-block;
  height: 16px;
}

.mat-mdc-form-field-bottom-align.mat-mdc-form-field-subscript-dynamic-size::before {
  content: unset;
}

.mat-mdc-form-field-hint-end {
  order: 1;
}

.mat-mdc-form-field-hint-wrapper {
  display: flex;
}

.mat-mdc-form-field-hint-spacer {
  flex: 1 0 1em;
}

.mat-mdc-form-field-error {
  display: block;
  color: var(--%NS%mat-form-field-error-text-color, var(--%NS%mat-sys-error));
}

.mat-mdc-form-field-subscript-wrapper,
.mat-mdc-form-field-bottom-align::before {
  -moz-osx-font-smoothing: grayscale;
  -webkit-font-smoothing: antialiased;
  font-family: var(--%NS%mat-form-field-subscript-text-font, var(--%NS%mat-sys-body-small-font));
  line-height: var(--%NS%mat-form-field-subscript-text-line-height, var(--%NS%mat-sys-body-small-line-height));
  font-size: var(--%NS%mat-form-field-subscript-text-size, var(--%NS%mat-sys-body-small-size));
  letter-spacing: var(--%NS%mat-form-field-subscript-text-tracking, var(--%NS%mat-sys-body-small-tracking));
  font-weight: var(--%NS%mat-form-field-subscript-text-weight, var(--%NS%mat-sys-body-small-weight));
}

.mat-mdc-form-field-focus-overlay {
  top: 0;
  left: 0;
  right: 0;
  bottom: 0;
  position: absolute;
  opacity: 0;
  pointer-events: none;
  background-color: var(--%NS%mat-form-field-state-layer-color, var(--%NS%mat-sys-on-surface));
}
.mat-mdc-text-field-wrapper:hover .mat-mdc-form-field-focus-overlay {
  opacity: var(--%NS%mat-form-field-hover-state-layer-opacity, var(--%NS%mat-sys-hover-state-layer-opacity));
}
.mat-mdc-form-field.mat-focused .mat-mdc-form-field-focus-overlay {
  opacity: var(--%NS%mat-form-field-focus-state-layer-opacity, 0);
}

select.mat-mdc-form-field-input-control {
  -moz-appearance: none;
  -webkit-appearance: none;
  background-color: transparent;
  display: inline-flex;
  box-sizing: border-box;
}
select.mat-mdc-form-field-input-control:not(:disabled) {
  cursor: pointer;
}
select.mat-mdc-form-field-input-control:not(.mat-mdc-native-select-inline) option {
  color: var(--%NS%mat-form-field-select-option-text-color, var(--%NS%mat-sys-neutral10));
}
select.mat-mdc-form-field-input-control:not(.mat-mdc-native-select-inline) option:disabled {
  color: var(--%NS%mat-form-field-select-disabled-option-text-color, color-mix(in srgb, var(--%NS%mat-sys-neutral10) 38%, transparent));
}

.mat-mdc-form-field-type-mat-native-select .mat-mdc-form-field-infix::after {
  content: "";
  width: 0;
  height: 0;
  border-left: 5px solid transparent;
  border-right: 5px solid transparent;
  border-top: 5px solid;
  position: absolute;
  right: 0;
  top: 50%;
  margin-top: -2.5px;
  pointer-events: none;
  color: var(--%NS%mat-form-field-enabled-select-arrow-color, var(--%NS%mat-sys-on-surface-variant));
}
[dir=rtl] .mat-mdc-form-field-type-mat-native-select .mat-mdc-form-field-infix::after {
  right: auto;
  left: 0;
}
.mat-mdc-form-field-type-mat-native-select.mat-focused .mat-mdc-form-field-infix::after {
  color: var(--%NS%mat-form-field-focus-select-arrow-color, var(--%NS%mat-sys-primary));
}
.mat-mdc-form-field-type-mat-native-select.mat-form-field-disabled .mat-mdc-form-field-infix::after {
  color: var(--%NS%mat-form-field-disabled-select-arrow-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}
.mat-mdc-form-field-type-mat-native-select .mat-mdc-form-field-input-control {
  padding-right: 15px;
}
[dir=rtl] .mat-mdc-form-field-type-mat-native-select .mat-mdc-form-field-input-control {
  padding-right: 0;
  padding-left: 15px;
}

@media (forced-colors: active) {
  .mat-form-field-appearance-fill .mat-mdc-text-field-wrapper {
    outline: solid 1px;
  }
}
@media (forced-colors: active) {
  .mat-form-field-appearance-fill.mat-form-field-disabled .mat-mdc-text-field-wrapper {
    outline-color: GrayText;
  }
}

@media (forced-colors: active) {
  .mat-form-field-appearance-fill.mat-focused .mat-mdc-text-field-wrapper {
    outline: dashed 3px;
  }
}

@media (forced-colors: active) {
  .mat-mdc-form-field.mat-focused .mdc-notched-outline {
    border: dashed 3px;
  }
}

.mat-mdc-form-field-input-control[type=date], .mat-mdc-form-field-input-control[type=datetime], .mat-mdc-form-field-input-control[type=datetime-local], .mat-mdc-form-field-input-control[type=month], .mat-mdc-form-field-input-control[type=week], .mat-mdc-form-field-input-control[type=time] {
  line-height: 1;
}
.mat-mdc-form-field-input-control::-webkit-datetime-edit {
  line-height: 1;
  padding: 0;
  margin-bottom: -2px;
}

.mat-mdc-form-field {
  --%NS%mat-mdc-form-field-floating-label-scale: 0.75;
  display: inline-flex;
  flex-direction: column;
  min-width: 0;
  text-align: left;
  -moz-osx-font-smoothing: grayscale;
  -webkit-font-smoothing: antialiased;
  font-family: var(--%NS%mat-form-field-container-text-font, var(--%NS%mat-sys-body-large-font));
  line-height: var(--%NS%mat-form-field-container-text-line-height, var(--%NS%mat-sys-body-large-line-height));
  font-size: var(--%NS%mat-form-field-container-text-size, var(--%NS%mat-sys-body-large-size));
  letter-spacing: var(--%NS%mat-form-field-container-text-tracking, var(--%NS%mat-sys-body-large-tracking));
  font-weight: var(--%NS%mat-form-field-container-text-weight, var(--%NS%mat-sys-body-large-weight));
}
.mat-mdc-form-field .mdc-text-field--outlined .mdc-floating-label--float-above {
  font-size: calc(var(--%NS%mat-form-field-outlined-label-text-populated-size) * var(--%NS%mat-mdc-form-field-floating-label-scale));
}
.mat-mdc-form-field .mdc-text-field--outlined .mdc-notched-outline--upgraded .mdc-floating-label--float-above {
  font-size: var(--%NS%mat-form-field-outlined-label-text-populated-size);
}
[dir=rtl] .mat-mdc-form-field {
  text-align: right;
}

.mat-mdc-form-field-flex {
  display: inline-flex;
  align-items: baseline;
  box-sizing: border-box;
  width: 100%;
}

.mat-mdc-text-field-wrapper {
  width: 100%;
  z-index: 0;
}

.mat-mdc-form-field-icon-prefix,
.mat-mdc-form-field-icon-suffix {
  align-self: center;
  line-height: 0;
  pointer-events: auto;
  position: relative;
  z-index: 1;
}
.mat-mdc-form-field-icon-prefix > .mat-icon,
.mat-mdc-form-field-icon-suffix > .mat-icon {
  padding: 0 12px;
  box-sizing: content-box;
}

.mat-mdc-form-field-icon-prefix {
  color: var(--%NS%mat-form-field-leading-icon-color, var(--%NS%mat-sys-on-surface-variant));
}
.mat-form-field-disabled .mat-mdc-form-field-icon-prefix {
  color: var(--%NS%mat-form-field-disabled-leading-icon-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}

.mat-mdc-form-field-icon-suffix {
  color: var(--%NS%mat-form-field-trailing-icon-color, var(--%NS%mat-sys-on-surface-variant));
}
.mat-form-field-disabled .mat-mdc-form-field-icon-suffix {
  color: var(--%NS%mat-form-field-disabled-trailing-icon-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}
.mat-form-field-invalid .mat-mdc-form-field-icon-suffix {
  color: var(--%NS%mat-form-field-error-trailing-icon-color, var(--%NS%mat-sys-error));
}
.mat-form-field-invalid:not(.mat-focused):not(.mat-form-field-disabled) .mat-mdc-text-field-wrapper:hover .mat-mdc-form-field-icon-suffix {
  color: var(--%NS%mat-form-field-error-hover-trailing-icon-color, var(--%NS%mat-sys-on-error-container));
}
.mat-form-field-invalid.mat-focused .mat-mdc-text-field-wrapper .mat-mdc-form-field-icon-suffix {
  color: var(--%NS%mat-form-field-error-focus-trailing-icon-color, var(--%NS%mat-sys-error));
}

.mat-mdc-form-field-icon-prefix,
[dir=rtl] .mat-mdc-form-field-icon-suffix {
  padding: 0 4px 0 0;
}

.mat-mdc-form-field-icon-suffix,
[dir=rtl] .mat-mdc-form-field-icon-prefix {
  padding: 0 0 0 4px;
}

.mat-mdc-form-field-subscript-wrapper .mat-icon,
.mat-mdc-form-field label .mat-icon {
  width: 1em;
  height: 1em;
  font-size: inherit;
}

.mat-mdc-form-field-infix {
  flex: auto;
  min-width: 0;
  width: 180px;
  position: relative;
  box-sizing: border-box;
}
.mat-mdc-form-field-infix:has(textarea[cols]) {
  width: auto;
}

.mat-mdc-form-field .mdc-notched-outline__notch {
  margin-left: -1px;
  -webkit-clip-path: inset(-9em -999em -9em 1px);
  clip-path: inset(-9em -999em -9em 1px);
}
[dir=rtl] .mat-mdc-form-field .mdc-notched-outline__notch {
  margin-left: 0;
  margin-right: -1px;
  -webkit-clip-path: inset(-9em 1px -9em -999em);
  clip-path: inset(-9em 1px -9em -999em);
}

.mat-mdc-form-field.mat-form-field-animations-enabled .mdc-floating-label {
  transition: transform 150ms cubic-bezier(0.4, 0, 0.2, 1), color 150ms cubic-bezier(0.4, 0, 0.2, 1);
}
.mat-mdc-form-field.mat-form-field-animations-enabled .mdc-text-field__input {
  transition: opacity 150ms cubic-bezier(0.4, 0, 0.2, 1);
}
.mat-mdc-form-field.mat-form-field-animations-enabled .mdc-text-field__input::placeholder {
  transition: opacity 67ms cubic-bezier(0.4, 0, 0.2, 1);
}
.mat-mdc-form-field.mat-form-field-animations-enabled .mdc-text-field__input::-moz-placeholder {
  transition: opacity 67ms cubic-bezier(0.4, 0, 0.2, 1);
}
.mat-mdc-form-field.mat-form-field-animations-enabled .mdc-text-field__input::-webkit-input-placeholder {
  transition: opacity 67ms cubic-bezier(0.4, 0, 0.2, 1);
}
.mat-mdc-form-field.mat-form-field-animations-enabled .mdc-text-field__input:-ms-input-placeholder {
  transition: opacity 67ms cubic-bezier(0.4, 0, 0.2, 1);
}
.mat-mdc-form-field.mat-form-field-animations-enabled.mdc-text-field--no-label .mdc-text-field__input::placeholder, .mat-mdc-form-field.mat-form-field-animations-enabled.mdc-text-field--focused .mdc-text-field__input::placeholder {
  transition-delay: 40ms;
  transition-duration: 110ms;
}
.mat-mdc-form-field.mat-form-field-animations-enabled.mdc-text-field--no-label .mdc-text-field__input::-moz-placeholder, .mat-mdc-form-field.mat-form-field-animations-enabled.mdc-text-field--focused .mdc-text-field__input::-moz-placeholder {
  transition-delay: 40ms;
  transition-duration: 110ms;
}
.mat-mdc-form-field.mat-form-field-animations-enabled.mdc-text-field--no-label .mdc-text-field__input::-webkit-input-placeholder, .mat-mdc-form-field.mat-form-field-animations-enabled.mdc-text-field--focused .mdc-text-field__input::-webkit-input-placeholder {
  transition-delay: 40ms;
  transition-duration: 110ms;
}
.mat-mdc-form-field.mat-form-field-animations-enabled.mdc-text-field--no-label .mdc-text-field__input:-ms-input-placeholder, .mat-mdc-form-field.mat-form-field-animations-enabled.mdc-text-field--focused .mdc-text-field__input:-ms-input-placeholder {
  transition-delay: 40ms;
  transition-duration: 110ms;
}
.mat-mdc-form-field.mat-form-field-animations-enabled .mdc-text-field--%NS%filled:not(.mdc-ripple-upgraded):focus .mdc-text-field__ripple::before {
  transition-duration: 75ms;
}
.mat-mdc-form-field.mat-form-field-animations-enabled .mdc-line-ripple::after {
  transition: transform 180ms cubic-bezier(0.4, 0, 0.2, 1), opacity 180ms cubic-bezier(0.4, 0, 0.2, 1);
}
.mat-mdc-form-field.mat-form-field-animations-enabled .mat-mdc-form-field-hint-wrapper,
.mat-mdc-form-field.mat-form-field-animations-enabled .mat-mdc-form-field-error-wrapper {
  animation-duration: 300ms;
}

.mdc-notched-outline .mdc-floating-label {
  max-width: calc(100% + 1px);
}

.mdc-notched-outline--upgraded .mdc-floating-label--float-above {
  max-width: calc(133.3333333333% + 1px);
}
`],encapsulation:2})})()}return e})();var Qo=(()=>{class e{isErrorState(t,i){return!!(t&&t.invalid&&(t.touched||i&&i.submitted))}isSignalErrorState(t){if(!t)return!1;let i=t().invalid(),r=t().touched();return i&&r}static \u0275fac=function(i){return new(i||e)};static \u0275prov=T({token:e,factory:e.\u0275fac})}return e})();var gu=class{_defaultMatcher;_parentFormGroup;_parentForm;_stateChanges;errorState=!1;matcher;ngControl;formField;constructor(n,t,i,r,o){this._defaultMatcher=n,this._parentFormGroup=i,this._parentForm=r,this._stateChanges=o,t?$t(t.field)&&!t.updateValueAndValidity?(this.formField=t,this.ngControl=null):(this.formField=null,this.ngControl=t):this.ngControl=this.formField=null}updateErrorState(){let n=this.errorState,t=this._getCurrentErrorState(this.matcher||this._defaultMatcher);t!==n&&(this.errorState=t,this._stateChanges.next())}_getCurrentErrorState(n){if(this.formField&&n?.isSignalErrorState)return n.isSignalErrorState(this.formField.field())??!1;let t=this._parentFormGroup||this._parentForm,i=this.ngControl?this.ngControl.control:null;return n?.isErrorState(i,t)??!1}};var Vr=(()=>{class e{static \u0275fac=function(i){return new(i||e)};static \u0275mod=ge({type:e});static \u0275inj=fe({imports:[Zo,ct]})}return e})();var _O=["button","checkbox","file","hidden","image","radio","range","reset","submit"],xO=new _("MAT_INPUT_CONFIG"),bu=(()=>{class e{_elementRef=u(W);_platform=u(Ye);ngControl=u(qi,{optional:!0,self:!0});_autofillMonitor=u(D0);_ngZone=u(q);_formField=u(xg,{optional:!0});_renderer=u(Ue);_uid=u(Nt).getId("mat-input-");_previousNativeValue;_inputValueAccessor;_signalBasedValueAccessor;_previousPlaceholder=null;_errorStateTracker;_config=u(xO,{optional:!0});_cleanupIosKeyup;_cleanupWebkitWheel;_isServer=!1;_isNativeSelect=!1;_isTextarea=!1;_isInFormField=!1;focused=!1;stateChanges=new k;controlType="mat-input";autofilled=!1;get disabled(){return this._disabled}set disabled(t){this._disabled=mn(t),this.focused&&(this.focused=!1,this.stateChanges.next())}_disabled=!1;get id(){return this._id}set id(t){this._id=t||this._uid}_id;placeholder;name;get required(){return this._required??this.ngControl?.control?.hasValidator(Us.required)??!1}set required(t){this._required=mn(t)}_required;get type(){return this._type}set type(t){this._type=t||"text",this._validateType(),!this._isTextarea&&Zh().has(this._type)&&(this._elementRef.nativeElement.type=this._type)}_type="text";get errorStateMatcher(){return this._errorStateTracker.matcher}set errorStateMatcher(t){this._errorStateTracker.matcher=t}userAriaDescribedBy;get value(){return this._signalBasedValueAccessor?this._signalBasedValueAccessor.value():this._inputValueAccessor.value}set value(t){t!==this.value&&(this._signalBasedValueAccessor?this._signalBasedValueAccessor.value.set(t):this._inputValueAccessor.value=t,this.stateChanges.next())}get readonly(){return this._readonly}set readonly(t){this._readonly=mn(t)}_readonly=!1;disabledInteractive;get errorState(){return this._errorStateTracker.errorState}set errorState(t){this._errorStateTracker.errorState=t}_neverEmptyInputTypes=["date","datetime","datetime-local","month","time","week"].filter(t=>Zh().has(t));constructor(){let t=u(Hs,{optional:!0}),i=u($s,{optional:!0}),r=u(Qo),o=u(uS,{optional:!0,self:!0}),a=u(dS,{optional:!0,self:!0}),s=this._elementRef.nativeElement,l=s.nodeName.toLowerCase();o?$t(o.value)?this._signalBasedValueAccessor=o:this._inputValueAccessor=o:this._inputValueAccessor=s,this._previousNativeValue=this.value,this.id=this.id,this._platform.IOS&&this._ngZone.runOutsideAngular(()=>{this._cleanupIosKeyup=this._renderer.listen(s,"keyup",this._iOSKeyupListener)}),this._errorStateTracker=new gu(r,a||this.ngControl,i,t,this.stateChanges),this._isServer=!this._platform.isBrowser,this._isNativeSelect=l==="select",this._isTextarea=l==="textarea",this._isInFormField=!!this._formField,this.disabledInteractive=this._config?.disabledInteractive||!1,this._isNativeSelect&&(this.controlType=s.multiple?"mat-native-select-multiple":"mat-native-select"),this._signalBasedValueAccessor&&on(()=>{this._signalBasedValueAccessor.value(),this.stateChanges.next()})}ngAfterViewInit(){this._platform.isBrowser&&this._autofillMonitor.monitor(this._elementRef.nativeElement).subscribe(t=>{this.autofilled=t.isAutofilled,this.stateChanges.next()})}ngOnChanges(){this.stateChanges.next()}ngOnDestroy(){this.stateChanges.complete(),this._platform.isBrowser&&this._autofillMonitor.stopMonitoring(this._elementRef.nativeElement),this._cleanupIosKeyup?.(),this._cleanupWebkitWheel?.()}ngDoCheck(){this.ngControl&&(this.updateErrorState(),this.ngControl.disabled!==null&&this.ngControl.disabled!==this.disabled&&(this.disabled=this.ngControl.disabled,this.stateChanges.next())),this._dirtyCheckNativeValue(),this._dirtyCheckPlaceholder()}focus(t){this._elementRef.nativeElement.focus(t)}updateErrorState(){this._errorStateTracker.updateErrorState()}_focusChanged(t){if(t!==this.focused){if(!this._isNativeSelect&&t&&this.disabled&&this.disabledInteractive){let i=this._elementRef.nativeElement;i.type==="number"?(i.type="text",i.setSelectionRange(0,0),i.type="number"):i.setSelectionRange(0,0)}this.focused=t,this.stateChanges.next()}}_onInput(){}_dirtyCheckNativeValue(){let t=this._elementRef.nativeElement.value;this._previousNativeValue!==t&&(this._previousNativeValue=t,this.stateChanges.next())}_dirtyCheckPlaceholder(){let t=this._getPlaceholder();if(t!==this._previousPlaceholder){let i=this._elementRef.nativeElement;this._previousPlaceholder=t,t?i.setAttribute("placeholder",t):i.removeAttribute("placeholder")}}_getPlaceholder(){return this.placeholder||null}_validateType(){_O.indexOf(this._type)>-1}_isNeverEmpty(){return this._neverEmptyInputTypes.indexOf(this._type)>-1}_isBadInput(){let t=this._elementRef.nativeElement.validity;return t&&t.badInput}get empty(){return!this._isNeverEmpty()&&!this._elementRef.nativeElement.value&&!this._isBadInput()&&!this.autofilled}get shouldLabelFloat(){if(this._isNativeSelect){let t=this._elementRef.nativeElement,i=t.options[0];return this.focused||t.multiple||!this.empty||!!(t.selectedIndex>-1&&i&&i.label)}else return this.focused&&!this.disabled||!this.empty}get describedByIds(){return this._elementRef.nativeElement.getAttribute("aria-describedby")?.split(" ")||[]}setDescribedByIds(t){let i=this._elementRef.nativeElement;t.length?i.setAttribute("aria-describedby",t.join(" ")):i.removeAttribute("aria-describedby")}onContainerClick(){this.focused||this.focus()}_isInlineSelect(){let t=this._elementRef.nativeElement;return this._isNativeSelect&&(t.multiple||t.size>1)}_iOSKeyupListener=t=>{let i=t.target;!i.value&&i.selectionStart===0&&i.selectionEnd===0&&(i.setSelectionRange(1,1),i.setSelectionRange(0,0))};_getReadonlyAttribute(){return this._isNativeSelect?null:this.readonly||this.disabled&&this.disabledInteractive?"true":null}static \u0275fac=function(i){return new(i||e)};static \u0275dir=M({type:e,selectors:[["input","matInput",""],["textarea","matInput",""],["select","matNativeControl",""],["input","matNativeControl",""],["textarea","matNativeControl",""]],hostAttrs:[1,"mat-mdc-input-element"],hostVars:21,hostBindings:function(i,r){i&1&&be("focus",function(){return r._focusChanged(!0)})("blur",function(){return r._focusChanged(!1)})("input",function(){return r._onInput()}),i&2&&(ln("id",r.id)("disabled",r.disabled&&!r.disabledInteractive)("required",r.required),Ee("name",r.name||null)("readonly",r._getReadonlyAttribute())("aria-disabled",r.disabled&&r.disabledInteractive?"true":null)("aria-invalid",r.empty&&r.required?null:r.errorState)("aria-required",r.required)("id",r.id),Z("mat-input-server",r._isServer)("mat-mdc-form-field-textarea-control",r._isInFormField&&r._isTextarea)("mat-mdc-form-field-input-control",r._isInFormField)("mat-mdc-input-disabled-interactive",r.disabledInteractive)("mdc-text-field__input",r._isInFormField)("mat-mdc-native-select-inline",r._isInlineSelect()))},inputs:{disabled:"disabled",id:"id",placeholder:"placeholder",name:"name",required:"required",type:"type",errorStateMatcher:"errorStateMatcher",userAriaDescribedBy:[0,"aria-describedby","userAriaDescribedBy"],value:"value",readonly:"readonly",disabledInteractive:[2,"disabledInteractive","disabledInteractive",we]},exportAs:["matInput"],features:[je([{provide:_g,useExisting:e}]),Je]})}return e})(),vu=(()=>{class e{static \u0275fac=function(i){return new(i||e)};static \u0275mod=ge({type:e});static \u0275inj=fe({imports:[Vr,Vr,I0,ct]})}return e})();var wO=new _("MAT_CARD_CONFIG"),yu=(()=>{class e{appearance;constructor(){let t=u(wO,{optional:!0});this.appearance=t?.appearance||"raised"}static \u0275fac=function(i){return new(i||e)};static \u0275cmp=(function(){return j({type:e,selectors:[["mat-card"]],hostAttrs:[1,"mat-mdc-card","mdc-card"],hostVars:8,hostBindings:function(r,o){r&2&&Z("mat-mdc-card-outlined",o.appearance==="outlined")("mdc-card--outlined",o.appearance==="outlined")("mat-mdc-card-filled",o.appearance==="filled")("mdc-card--filled",o.appearance==="filled")},inputs:{appearance:"appearance"},exportAs:["matCard"],ngContentSelectors:["*"],decls:1,vars:0,template:function(r,o){r&1&&(Oe(),U(0))},styles:[`.mat-mdc-card {
  display: flex;
  flex-direction: column;
  box-sizing: border-box;
  position: relative;
  border-style: solid;
  border-width: 0;
  background-color: var(--%NS%mat-card-elevated-container-color, var(--%NS%mat-sys-surface-container-low));
  border-color: var(--%NS%mat-card-elevated-container-color, var(--%NS%mat-sys-surface-container-low));
  border-radius: var(--%NS%mat-card-elevated-container-shape, var(--%NS%mat-sys-corner-medium));
  box-shadow: var(--%NS%mat-card-elevated-container-elevation, var(--%NS%mat-sys-level1));
}
.mat-mdc-card::after {
  position: absolute;
  top: 0;
  left: 0;
  width: 100%;
  height: 100%;
  border: solid 1px transparent;
  content: "";
  display: block;
  pointer-events: none;
  box-sizing: border-box;
  border-radius: var(--%NS%mat-card-elevated-container-shape, var(--%NS%mat-sys-corner-medium));
}

.mat-mdc-card-outlined {
  background-color: var(--%NS%mat-card-outlined-container-color, var(--%NS%mat-sys-surface));
  border-radius: var(--%NS%mat-card-outlined-container-shape, var(--%NS%mat-sys-corner-medium));
  border-width: var(--%NS%mat-card-outlined-outline-width, 1px);
  border-color: var(--%NS%mat-card-outlined-outline-color, var(--%NS%mat-sys-outline-variant));
  box-shadow: var(--%NS%mat-card-outlined-container-elevation, var(--%NS%mat-sys-level0));
}
.mat-mdc-card-outlined::after {
  border: none;
}

.mat-mdc-card-filled {
  background-color: var(--%NS%mat-card-filled-container-color, var(--%NS%mat-sys-surface-container-highest));
  border-radius: var(--%NS%mat-card-filled-container-shape, var(--%NS%mat-sys-corner-medium));
  box-shadow: var(--%NS%mat-card-filled-container-elevation, var(--%NS%mat-sys-level0));
}

.mdc-card__media {
  position: relative;
  box-sizing: border-box;
  background-repeat: no-repeat;
  background-position: center;
  background-size: cover;
}
.mdc-card__media::before {
  display: block;
  content: "";
}
.mdc-card__media:first-child {
  border-top-left-radius: inherit;
  border-top-right-radius: inherit;
}
.mdc-card__media:last-child {
  border-bottom-left-radius: inherit;
  border-bottom-right-radius: inherit;
}

.mat-mdc-card-actions {
  display: flex;
  flex-direction: row;
  align-items: center;
  box-sizing: border-box;
  min-height: 52px;
  padding: 8px;
}

.mat-mdc-card-title {
  font-family: var(--%NS%mat-card-title-text-font, var(--%NS%mat-sys-title-large-font));
  line-height: var(--%NS%mat-card-title-text-line-height, var(--%NS%mat-sys-title-large-line-height));
  font-size: var(--%NS%mat-card-title-text-size, var(--%NS%mat-sys-title-large-size));
  letter-spacing: var(--%NS%mat-card-title-text-tracking, var(--%NS%mat-sys-title-large-tracking));
  font-weight: var(--%NS%mat-card-title-text-weight, var(--%NS%mat-sys-title-large-weight));
}

.mat-mdc-card-subtitle {
  color: var(--%NS%mat-card-subtitle-text-color, var(--%NS%mat-sys-on-surface));
  font-family: var(--%NS%mat-card-subtitle-text-font, var(--%NS%mat-sys-title-medium-font));
  line-height: var(--%NS%mat-card-subtitle-text-line-height, var(--%NS%mat-sys-title-medium-line-height));
  font-size: var(--%NS%mat-card-subtitle-text-size, var(--%NS%mat-sys-title-medium-size));
  letter-spacing: var(--%NS%mat-card-subtitle-text-tracking, var(--%NS%mat-sys-title-medium-tracking));
  font-weight: var(--%NS%mat-card-subtitle-text-weight, var(--%NS%mat-sys-title-medium-weight));
}

.mat-mdc-card-title,
.mat-mdc-card-subtitle {
  display: block;
  margin: 0;
}
.mat-mdc-card-avatar ~ .mat-mdc-card-header-text .mat-mdc-card-title,
.mat-mdc-card-avatar ~ .mat-mdc-card-header-text .mat-mdc-card-subtitle {
  padding: 16px 16px 0;
}

.mat-mdc-card-header {
  display: flex;
  padding: 16px 16px 0;
}

.mat-mdc-card-content {
  display: block;
  padding: 0 16px;
}
.mat-mdc-card-content:first-child {
  padding-top: 16px;
}
.mat-mdc-card-content:last-child {
  padding-bottom: 16px;
}

.mat-mdc-card-title-group {
  display: flex;
  justify-content: space-between;
  width: 100%;
}

.mat-mdc-card-avatar {
  height: 40px;
  width: 40px;
  border-radius: 50%;
  flex-shrink: 0;
  margin-bottom: 16px;
  object-fit: cover;
}
.mat-mdc-card-avatar ~ .mat-mdc-card-header-text .mat-mdc-card-subtitle,
.mat-mdc-card-avatar ~ .mat-mdc-card-header-text .mat-mdc-card-title {
  line-height: normal;
}

.mat-mdc-card-sm-image {
  width: 80px;
  height: 80px;
}

.mat-mdc-card-md-image {
  width: 112px;
  height: 112px;
}

.mat-mdc-card-lg-image {
  width: 152px;
  height: 152px;
}

.mat-mdc-card-xl-image {
  width: 240px;
  height: 240px;
}

.mat-mdc-card-subtitle ~ .mat-mdc-card-title,
.mat-mdc-card-title ~ .mat-mdc-card-subtitle,
.mat-mdc-card-header .mat-mdc-card-header-text .mat-mdc-card-title,
.mat-mdc-card-header .mat-mdc-card-header-text .mat-mdc-card-subtitle,
.mat-mdc-card-title-group .mat-mdc-card-title,
.mat-mdc-card-title-group .mat-mdc-card-subtitle {
  padding-top: 0;
}

.mat-mdc-card-content > :last-child:not(.mat-mdc-card-footer) {
  margin-bottom: 0;
}

.mat-mdc-card-actions-align-end {
  justify-content: flex-end;
}
`],encapsulation:2})})()}return e})(),_u=(()=>{class e{static \u0275fac=function(i){return new(i||e)};static \u0275dir=M({type:e,selectors:[["mat-card-title"],["","mat-card-title",""],["","matCardTitle",""]],hostAttrs:[1,"mat-mdc-card-title"]})}return e})();var xu=(()=>{class e{align="start";static \u0275fac=function(i){return new(i||e)};static \u0275dir=M({type:e,selectors:[["mat-card-actions"]],hostAttrs:[1,"mat-mdc-card-actions","mdc-card__actions"],hostVars:2,hostBindings:function(i,r){i&2&&Z("mat-mdc-card-actions-align-end",r.align==="end")},inputs:{align:"align"},exportAs:["matCardActions"]})}return e})(),wu=(()=>{class e{static \u0275fac=function(i){return new(i||e)};static \u0275cmp=(function(){let t=[[["","mat-card-avatar",""],["","matCardAvatar",""]],[["mat-card-title"],["mat-card-subtitle"],["","mat-card-title",""],["","mat-card-subtitle",""],["","matCardTitle",""],["","matCardSubtitle",""]],"*"];return j({type:e,selectors:[["mat-card-header"]],hostAttrs:[1,"mat-mdc-card-header"],ngContentSelectors:["[mat-card-avatar], [matCardAvatar]",`mat-card-title, mat-card-subtitle,
      [mat-card-title], [mat-card-subtitle],
      [matCardTitle], [matCardSubtitle]`,"*"],decls:4,vars:0,consts:[[1,"mat-mdc-card-header-text"]],template:function(o,a){o&1&&(Oe(t),U(0),xe(1,"div",0),U(2,1),Ce(),U(3,2))},encapsulation:2})})()}return e})();var Su=(()=>{class e{static \u0275fac=function(i){return new(i||e)};static \u0275mod=ge({type:e});static \u0275inj=fe({imports:[ct]})}return e})();var qs=(()=>{class e{_listeners=[];notify(t,i){for(let r of this._listeners)r(t,i)}listen(t){return this._listeners.push(t),()=>{this._listeners=this._listeners.filter(i=>t!==i)}}ngOnDestroy(){this._listeners=[]}static \u0275fac=function(i){return new(i||e)};static \u0275prov=T({token:e,factory:e.\u0275fac})}return e})();var wg=new _("CdkAccordion"),SS=(()=>{class e{_stateChanges=new k;_openCloseAllActions=new k;id=u(Nt).getId("cdk-accordion-");multi=!1;openAll(){this.multi&&this._openCloseAllActions.next(!0)}closeAll(){this._openCloseAllActions.next(!1)}ngOnChanges(t){this._stateChanges.next(t)}ngOnDestroy(){this._stateChanges.complete(),this._openCloseAllActions.complete()}static \u0275fac=function(i){return new(i||e)};static \u0275dir=M({type:e,selectors:[["cdk-accordion"],["","cdkAccordion",""]],inputs:{multi:[2,"multi","multi",we]},exportAs:["cdkAccordion"],features:[je([{provide:wg,useExisting:e}]),Je]})}return e})(),CS=(()=>{class e{accordion=u(wg,{optional:!0,skipSelf:!0});_changeDetectorRef=u($e);_expansionDispatcher=u(qs);_openCloseAllSubscription=pe.EMPTY;closed=new te;opened=new te;destroyed=new te;expandedChange=new te;id=u(Nt).getId("cdk-accordion-child-");get expanded(){return this._expanded}set expanded(t){if(this._expanded!==t){if(this._expanded=t,this.expandedChange.emit(t),t){this.opened.emit();let i=this.accordion?this.accordion.id:this.id;this._expansionDispatcher.notify(this.id,i)}else this.closed.emit();this._changeDetectorRef.markForCheck()}}_expanded=!1;get disabled(){return this._disabled()}set disabled(t){this._disabled.set(t)}_disabled=A(!1);_removeUniqueSelectionListener=()=>{};ngOnInit(){this._removeUniqueSelectionListener=this._expansionDispatcher.listen((t,i)=>{this.accordion&&!this.accordion.multi&&this.accordion.id===i&&this.id!==t&&(this.expanded=!1)}),this.accordion&&(this._openCloseAllSubscription=this._subscribeToOpenCloseAllActions())}ngOnDestroy(){this.opened.complete(),this.closed.complete(),this.destroyed.emit(),this.destroyed.complete(),this._removeUniqueSelectionListener(),this._openCloseAllSubscription.unsubscribe()}toggle(){this.disabled||(this.expanded=!this.expanded)}close(){this.disabled||(this.expanded=!1)}open(){this.disabled||(this.expanded=!0)}_subscribeToOpenCloseAllActions(){return this.accordion._openCloseAllActions.subscribe(t=>{this.disabled||(this.expanded=t)})}static \u0275fac=function(i){return new(i||e)};static \u0275dir=M({type:e,selectors:[["cdk-accordion-item"],["","cdkAccordionItem",""]],inputs:{expanded:[2,"expanded","expanded",we],disabled:[2,"disabled","disabled",we]},outputs:{closed:"closed",opened:"opened",destroyed:"destroyed",expandedChange:"expandedChange"},exportAs:["cdkAccordionItem"],features:[je([{provide:wg,useValue:void 0}])]})}return e})();var Ws=class{_attachedHost=null;attach(n){return this._attachedHost=n,n.attach(this)}detach(){let n=this._attachedHost;n!=null&&(this._attachedHost=null,n.detach())}get isAttached(){return this._attachedHost!=null}setAttachedHost(n){this._attachedHost=n}},Sg=class extends Ws{component;viewContainerRef;injector;projectableNodes;bindings;directives;constructor(n,t,i,r,o,a){super(),this.component=n,this.viewContainerRef=t,this.injector=i,this.projectableNodes=r,this.bindings=o||null,this.directives=a||null}},Ki=class extends Ws{templateRef;viewContainerRef;context;injector;constructor(n,t,i,r){super(),this.templateRef=n,this.viewContainerRef=t,this.context=i,this.injector=r}get origin(){return this.templateRef.elementRef}attach(n,t=this.context){return this.context=t,super.attach(n)}detach(){return this.context=void 0,super.detach()}},Cg=class extends Ws{element;constructor(n){super(),this.element=n instanceof W?n.nativeElement:n}},Cu=class{_attachedPortal=null;_disposeFn=null;_isDisposed=!1;hasAttached(){return!!this._attachedPortal}attach(n){if(n instanceof Sg)return this._attachedPortal=n,this.attachComponentPortal(n);if(n instanceof Ki)return this._attachedPortal=n,this.attachTemplatePortal(n);if(this.attachDomPortal&&n instanceof Cg)return this._attachedPortal=n,this.attachDomPortal(n)}attachDomPortal=null;detach(){this._attachedPortal&&(this._attachedPortal.setAttachedHost(null),this._attachedPortal=null),this._invokeDisposeFn()}dispose(){this.hasAttached()&&this.detach(),this._invokeDisposeFn(),this._isDisposed=!0}setDisposeFn(n){this._disposeFn=n}_invokeDisposeFn(){this._disposeFn&&(this._disposeFn(),this._disposeFn=null)}};var Eu=(()=>{class e extends Cu{_moduleRef=u(Rn,{optional:!0});_document=u(se);_viewContainerRef=u(Ft);_isInitialized=!1;_attachedRef=null;get portal(){return this._attachedPortal}set portal(t){this.hasAttached()&&!t&&!this._isInitialized||(this.hasAttached()&&super.detach(),t&&super.attach(t),this._attachedPortal=t||null)}attached=new te;get attachedRef(){return this._attachedRef}ngOnInit(){this._isInitialized=!0}ngOnDestroy(){super.dispose(),this._attachedRef=this._attachedPortal=null}attachComponentPortal(t){t.setAttachedHost(this);let i=t.viewContainerRef!=null?t.viewContainerRef:this._viewContainerRef,r=i.createComponent(t.component,{index:i.length,injector:t.injector||i.injector,projectableNodes:t.projectableNodes||void 0,ngModuleRef:this._moduleRef||void 0,bindings:t.bindings||void 0,directives:t.directives||void 0});return i!==this._viewContainerRef&&this._insertContent(r.hostView.rootNodes[0]),super.setDisposeFn(()=>r.destroy()),this._attachedPortal=t,this._attachedRef=r,this.attached.emit(r),r}attachTemplatePortal(t){t.setAttachedHost(this);let i=this._viewContainerRef.createEmbeddedView(t.templateRef,t.context,{injector:t.injector});return super.setDisposeFn(()=>this._viewContainerRef.clear()),this._attachedPortal=t,this._attachedRef=i,this.attached.emit(i),i}attachDomPortal=t=>{let i=t.element;i.parentNode;let r=this._document.createComment("dom-portal");t.setAttachedHost(this),i.parentNode.insertBefore(r,i),this._insertContent(i),this._attachedPortal=t,super.setDisposeFn(()=>r.parentNode?.replaceChild(i,r))};_insertContent(t){let i=this._viewContainerRef.element.nativeElement;i.nodeType===i.ELEMENT_NODE?i.appendChild(t):i.parentNode?.insertBefore(t,i)}static \u0275fac=(()=>{let t;return function(r){return(t||(t=et(e)))(r||e)}})();static \u0275dir=M({type:e,selectors:[["","cdkPortalOutlet",""]],inputs:{portal:[0,"cdkPortalOutlet","portal"]},outputs:{attached:"attached"},exportAs:["cdkPortalOutlet"],features:[_e]})}return e})();var Eg=new _("MAT_ACCORDION"),IS=new _("MAT_EXPANSION_PANEL"),SO=(()=>{class e{_template=u(Et);_expansionPanel=u(IS,{optional:!0});static \u0275fac=function(i){return new(i||e)};static \u0275dir=M({type:e,selectors:[["ng-template","matExpansionPanelContent",""]]})}return e})(),MS=new _("MAT_EXPANSION_PANEL_DEFAULT_OPTIONS"),Dg=(()=>{class e extends CS{_viewContainerRef=u(Ft);_animationsDisabled=Lt();_document=u(se);_ngZone=u(q);_elementRef=u(W);_renderer=u(Ue);_cleanupTransitionEnd;get hideToggle(){return this._hideToggle||this.accordion&&this.accordion.hideToggle}set hideToggle(t){this._hideToggle=t}_hideToggle=!1;get togglePosition(){return this._togglePosition||this.accordion&&this.accordion.togglePosition}set togglePosition(t){this._togglePosition=t}_togglePosition;afterExpand=new te;afterCollapse=new te;_inputChanges=new k;accordion=u(Eg,{optional:!0,skipSelf:!0});_lazyContent;_body;_bodyWrapper;_portal;_headerId=u(Nt).getId("mat-expansion-panel-header-");constructor(){super();let t=u(MS,{optional:!0});this._expansionDispatcher=u(qs),t&&(this.hideToggle=t.hideToggle)}_hasSpacing(){return this.accordion?this.expanded&&this.accordion.displayMode==="default":!1}_getExpandedState(){return this.expanded?"expanded":"collapsed"}toggle(){this.expanded=!this.expanded}close(){this.expanded=!1}open(){this.expanded=!0}ngAfterContentInit(){this._lazyContent&&this._lazyContent._expansionPanel===this&&this.opened.pipe(dt(null),Ae(()=>this.expanded&&!this._portal),At(1)).subscribe(()=>{this._portal=new Ki(this._lazyContent._template,this._viewContainerRef)}),this._setupAnimationEvents()}ngOnChanges(t){this._inputChanges.next(t)}ngOnDestroy(){super.ngOnDestroy(),this._cleanupTransitionEnd?.(),this._inputChanges.complete()}_containsFocus(){if(this._body){let t=this._document.activeElement,i=this._body.nativeElement;return t===i||i.contains(t)}return!1}_transitionEndListener=({target:t,propertyName:i})=>{t===this._bodyWrapper?.nativeElement&&i==="grid-template-rows"&&this._ngZone.run(()=>{this.expanded?this.afterExpand.emit():this.afterCollapse.emit()})};_setupAnimationEvents(){this._ngZone.runOutsideAngular(()=>{this._animationsDisabled?(this.opened.subscribe(()=>this._ngZone.run(()=>this.afterExpand.emit())),this.closed.subscribe(()=>this._ngZone.run(()=>this.afterCollapse.emit()))):setTimeout(()=>{let t=this._elementRef.nativeElement;this._cleanupTransitionEnd=this._renderer.listen(t,"transitionend",this._transitionEndListener),t.classList.add("mat-expansion-panel-animations-enabled")},200)})}static \u0275fac=function(i){return new(i||e)};static \u0275cmp=(function(){let t=["body"],i=["bodyWrapper"],r=[[["mat-expansion-panel-header"]],"*",[["mat-action-row"]]],o=["mat-expansion-panel-header","*","mat-action-row"];function a(s,l){}return j({type:e,selectors:[["mat-expansion-panel"]],contentQueries:function(l,c,d){if(l&1&&rt(d,SO,5),l&2){let m;Q(m=X())&&(c._lazyContent=m.first)}},viewQuery:function(l,c){if(l&1&&Wt(t,5)(i,5),l&2){let d;Q(d=X())&&(c._body=d.first),Q(d=X())&&(c._bodyWrapper=d.first)}},hostAttrs:[1,"mat-expansion-panel"],hostVars:4,hostBindings:function(l,c){l&2&&Z("mat-expanded",c.expanded)("mat-expansion-panel-spacing",c._hasSpacing())},inputs:{hideToggle:[2,"hideToggle","hideToggle",we],togglePosition:"togglePosition"},outputs:{afterExpand:"afterExpand",afterCollapse:"afterCollapse"},exportAs:["matExpansionPanel"],features:[je([{provide:Eg,useValue:void 0},{provide:IS,useExisting:e}]),_e,Je],ngContentSelectors:o,decls:9,vars:4,consts:[["bodyWrapper",""],["body",""],[1,"mat-expansion-panel-content-wrapper"],["role","region",1,"mat-expansion-panel-content",3,"id"],[1,"mat-expansion-panel-body"],[3,"cdkPortalOutlet"]],template:function(l,c){l&1&&(Oe(r),U(0),b(1,"div",2,0)(3,"div",3,1)(5,"div",4),U(6,1),It(7,a,0,0,"ng-template",5),y(),U(8,2),y()()),l&2&&(C(),Ee("inert",c.expanded?null:""),C(2),K("id",c.id),Ee("aria-labelledby",c._headerId),C(4),K("cdkPortalOutlet",c._portal))},dependencies:[Eu],styles:[`.mat-expansion-panel {
  box-sizing: content-box;
  display: block;
  margin: 0;
  overflow: hidden;
}
.mat-expansion-panel.mat-expansion-panel-animations-enabled {
  transition: margin 225ms cubic-bezier(0.4, 0, 0.2, 1), box-shadow 280ms cubic-bezier(0.4, 0, 0.2, 1);
}
.mat-expansion-panel {
  position: relative;
  background: var(--%NS%mat-expansion-container-background-color, var(--%NS%mat-sys-surface));
  color: var(--%NS%mat-expansion-container-text-color, var(--%NS%mat-sys-on-surface));
  border-radius: var(--%NS%mat-expansion-container-shape, 12px);
}
.mat-expansion-panel:not([class*=mat-elevation-z]) {
  box-shadow: var(--%NS%mat-expansion-container-elevation-shadow, 0px 3px 1px -2px rgba(0, 0, 0, 0.2), 0px 2px 2px 0px rgba(0, 0, 0, 0.14), 0px 1px 5px 0px rgba(0, 0, 0, 0.12));
}
.mat-accordion .mat-expansion-panel:not(.mat-expanded), .mat-accordion .mat-expansion-panel:not(.mat-expansion-panel-spacing) {
  border-radius: 0;
}
.mat-accordion .mat-expansion-panel:first-of-type {
  border-top-right-radius: var(--%NS%mat-expansion-container-shape, 12px);
  border-top-left-radius: var(--%NS%mat-expansion-container-shape, 12px);
}
.mat-accordion .mat-expansion-panel:last-of-type {
  border-bottom-right-radius: var(--%NS%mat-expansion-container-shape, 12px);
  border-bottom-left-radius: var(--%NS%mat-expansion-container-shape, 12px);
}
@media (forced-colors: active) {
  .mat-expansion-panel {
    outline: solid 1px;
  }
}

.mat-expansion-panel-content-wrapper {
  display: grid;
  grid-template-rows: 0fr;
  grid-template-columns: 100%;
}
.mat-expansion-panel-animations-enabled .mat-expansion-panel-content-wrapper {
  transition: grid-template-rows 225ms cubic-bezier(0.4, 0, 0.2, 1);
}
.mat-expansion-panel.mat-expanded > .mat-expansion-panel-content-wrapper {
  grid-template-rows: 1fr;
}
@supports not (grid-template-rows: 0fr) {
  .mat-expansion-panel-content-wrapper {
    height: 0;
  }
  .mat-expansion-panel.mat-expanded > .mat-expansion-panel-content-wrapper {
    height: auto;
  }
}
@media print {
  .mat-expansion-panel-content-wrapper {
    height: 0;
  }
  .mat-expansion-panel.mat-expanded > .mat-expansion-panel-content-wrapper {
    height: auto;
  }
}

.mat-expansion-panel-content {
  display: flex;
  flex-direction: column;
  overflow: visible;
  min-height: 0;
  visibility: hidden;
}
.mat-expansion-panel-animations-enabled .mat-expansion-panel-content {
  transition: visibility 190ms linear;
}
.mat-expansion-panel.mat-expanded > .mat-expansion-panel-content-wrapper > .mat-expansion-panel-content {
  visibility: visible;
}
.mat-expansion-panel-content {
  font-family: var(--%NS%mat-expansion-container-text-font, var(--%NS%mat-sys-body-large-font));
  font-size: var(--%NS%mat-expansion-container-text-size, var(--%NS%mat-sys-body-large-size));
  font-weight: var(--%NS%mat-expansion-container-text-weight, var(--%NS%mat-sys-body-large-weight));
  line-height: var(--%NS%mat-expansion-container-text-line-height, var(--%NS%mat-sys-body-large-line-height));
  letter-spacing: var(--%NS%mat-expansion-container-text-tracking, var(--%NS%mat-sys-body-large-tracking));
}

.mat-expansion-panel-body {
  padding: 0 24px 16px;
}

.mat-expansion-panel-spacing {
  margin: 16px 0;
}
.mat-accordion > .mat-expansion-panel-spacing:first-child, .mat-accordion > *:first-child:not(.mat-expansion-panel) .mat-expansion-panel-spacing {
  margin-top: 0;
}
.mat-accordion > .mat-expansion-panel-spacing:last-child, .mat-accordion > *:last-child:not(.mat-expansion-panel) .mat-expansion-panel-spacing {
  margin-bottom: 0;
}

.mat-action-row {
  border-top-style: solid;
  border-top-width: 1px;
  display: flex;
  flex-direction: row;
  justify-content: flex-end;
  padding: 16px 8px 16px 24px;
  border-top-color: var(--%NS%mat-expansion-actions-divider-color, var(--%NS%mat-sys-outline));
}
.mat-action-row .mat-button-base,
.mat-action-row .mat-mdc-button-base {
  margin-left: 8px;
}
[dir=rtl] .mat-action-row .mat-button-base,
[dir=rtl] .mat-action-row .mat-mdc-button-base {
  margin-left: 0;
  margin-right: 8px;
}
`],encapsulation:2})})()}return e})(),NS=(()=>{class e{static \u0275fac=function(i){return new(i||e)};static \u0275dir=M({type:e,selectors:[["mat-action-row"]],hostAttrs:[1,"mat-action-row"]})}return e})(),Ig=(()=>{class e{panel=u(Dg,{host:!0});_element=u(W);_focusMonitor=u(Or);_changeDetectorRef=u($e);_parentChangeSubscription=pe.EMPTY;constructor(){u(Xt).load(Hi);let t=this.panel,i=u(MS,{optional:!0}),r=u(new Li("tabindex"),{optional:!0}),o=t.accordion?t.accordion._stateChanges.pipe(Ae(a=>!!(a.hideToggle||a.togglePosition))):ze;this.tabIndex=parseInt(r||"")||0,this._parentChangeSubscription=ir(t.opened,t.closed,o,t._inputChanges.pipe(Ae(a=>!!(a.hideToggle||a.disabled||a.togglePosition)))).subscribe(()=>this._changeDetectorRef.markForCheck()),t.closed.pipe(Ae(()=>t._containsFocus())).subscribe(()=>this._focusMonitor.focusVia(this._element,"program")),i&&(this.expandedHeight=i.expandedHeight,this.collapsedHeight=i.collapsedHeight)}expandedHeight;collapsedHeight;tabIndex=0;get disabled(){return this.panel.disabled}_toggle(){this.disabled||this.panel.toggle()}_isExpanded(){return this.panel.expanded}_getExpandedState(){return this.panel._getExpandedState()}_getPanelId(){return this.panel.id}_getTogglePosition(){return this.panel.togglePosition}_showToggle(){return!this.panel.hideToggle&&!this.panel.disabled}_getHeaderHeight(){let t=this._isExpanded();return t&&this.expandedHeight?this.expandedHeight:!t&&this.collapsedHeight?this.collapsedHeight:null}_keydown(t){switch(t.keyCode){case 32:case 13:$o(t)||(t.preventDefault(),this._toggle());break;default:this.panel.accordion&&this.panel.accordion._handleHeaderKeydown(t);return}}focus(t,i){t?this._focusMonitor.focusVia(this._element,t,i):this._element.nativeElement.focus(i)}ngAfterViewInit(){this._focusMonitor.monitor(this._element).subscribe(t=>{t&&this.panel.accordion&&this.panel.accordion._handleHeaderFocus(this)})}ngOnDestroy(){this._parentChangeSubscription.unsubscribe(),this._focusMonitor.stopMonitoring(this._element)}static \u0275fac=function(i){return new(i||e)};static \u0275cmp=(function(){let t=[[["mat-panel-title"]],[["mat-panel-description"]],"*"],i=["mat-panel-title","mat-panel-description","*"];function r(o,a){o&1&&(xe(0,"span",1),Ta(),xe(1,"svg",2),vt(2,"path",3),Ce()())}return j({type:e,selectors:[["mat-expansion-panel-header"]],hostAttrs:["role","button",1,"mat-expansion-panel-header","mat-focus-indicator"],hostVars:13,hostBindings:function(a,s){a&1&&be("click",function(){return s._toggle()})("keydown",function(c){return s._keydown(c)}),a&2&&(Ee("id",s.panel._headerId)("tabindex",s.disabled?-1:s.tabIndex)("aria-controls",s._getPanelId())("aria-expanded",s._isExpanded())("aria-disabled",s.panel.disabled),Co("height",s._getHeaderHeight()),Z("mat-expanded",s._isExpanded())("mat-expansion-toggle-indicator-after",s._getTogglePosition()==="after")("mat-expansion-toggle-indicator-before",s._getTogglePosition()==="before"))},inputs:{expandedHeight:"expandedHeight",collapsedHeight:"collapsedHeight",tabIndex:[2,"tabIndex","tabIndex",o=>o==null?0:Eo(o)]},ngContentSelectors:i,decls:5,vars:3,consts:[[1,"mat-content"],[1,"mat-expansion-indicator"],["xmlns","http://www.w3.org/2000/svg","viewBox","0 -960 960 960","aria-hidden","true","focusable","false"],["d","M480-345 240-585l56-56 184 184 184-184 56 56-240 240Z"]],template:function(a,s){a&1&&(Oe(t),xe(0,"span",0),U(1),U(2,1),U(3,2),Ce(),de(4,r,3,0,"span",1)),a&2&&(Z("mat-content-hide-toggle",!s._showToggle()),C(4),ue(s._showToggle()?4:-1))},styles:[`.mat-expansion-panel-header {
  display: flex;
  flex-direction: row;
  align-items: center;
  padding: 0 24px;
  border-radius: inherit;
  outline: 0;
}
.mat-expansion-panel-animations-enabled .mat-expansion-panel-header {
  transition: height 225ms cubic-bezier(0.4, 0, 0.2, 1);
}
.mat-expansion-panel-header::before {
  border-radius: inherit;
}
.mat-expansion-panel-header {
  height: var(--%NS%mat-expansion-header-collapsed-state-height, 48px);
  font-family: var(--%NS%mat-expansion-header-text-font, var(--%NS%mat-sys-title-medium-font));
  font-size: var(--%NS%mat-expansion-header-text-size, var(--%NS%mat-sys-title-medium-size));
  font-weight: var(--%NS%mat-expansion-header-text-weight, var(--%NS%mat-sys-title-medium-weight));
  line-height: var(--%NS%mat-expansion-header-text-line-height, var(--%NS%mat-sys-title-medium-line-height));
  letter-spacing: var(--%NS%mat-expansion-header-text-tracking, var(--%NS%mat-sys-title-medium-tracking));
}
.mat-expansion-panel-header.mat-expanded {
  height: var(--%NS%mat-expansion-header-expanded-state-height, 64px);
}
.mat-expansion-panel-header[aria-disabled=true] {
  color: var(--%NS%mat-expansion-header-disabled-state-text-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) 38%, transparent));
}
.mat-expansion-panel-header:not([aria-disabled=true]) {
  cursor: pointer;
}
.mat-expansion-panel:not(.mat-expanded) .mat-expansion-panel-header:not([aria-disabled=true]):hover {
  background: var(--%NS%mat-expansion-header-hover-state-layer-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) calc(var(--%NS%mat-sys-hover-state-layer-opacity) * 100%), transparent));
}
@media (hover: none) {
  .mat-expansion-panel:not(.mat-expanded) .mat-expansion-panel-header:not([aria-disabled=true]):hover {
    background: var(--%NS%mat-expansion-container-background-color, var(--%NS%mat-sys-surface));
  }
}
.mat-expansion-panel .mat-expansion-panel-header:not([aria-disabled=true]).cdk-keyboard-focused, .mat-expansion-panel .mat-expansion-panel-header:not([aria-disabled=true]).cdk-program-focused {
  background: var(--%NS%mat-expansion-header-focus-state-layer-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) calc(var(--%NS%mat-sys-focus-state-layer-opacity) * 100%), transparent));
}
.mat-expansion-panel-header._mat-animation-noopable {
  transition: none;
}
.mat-expansion-panel-header.mat-expanded:focus, .mat-expansion-panel-header.mat-expanded:hover {
  background: inherit;
}
.mat-expansion-panel-header.mat-expansion-toggle-indicator-before {
  flex-direction: row-reverse;
}
.mat-expansion-panel-header.mat-expansion-toggle-indicator-before .mat-expansion-indicator {
  margin: 0 16px 0 0;
}
[dir=rtl] .mat-expansion-panel-header.mat-expansion-toggle-indicator-before .mat-expansion-indicator {
  margin: 0 0 0 16px;
}

.mat-content {
  display: flex;
  flex: 1;
  flex-direction: row;
  overflow: hidden;
}
.mat-content.mat-content-hide-toggle {
  margin-right: 8px;
}
[dir=rtl] .mat-content.mat-content-hide-toggle {
  margin-right: 0;
  margin-left: 8px;
}
.mat-expansion-toggle-indicator-before .mat-content.mat-content-hide-toggle {
  margin-left: 24px;
  margin-right: 0;
}
[dir=rtl] .mat-expansion-toggle-indicator-before .mat-content.mat-content-hide-toggle {
  margin-right: 24px;
  margin-left: 0;
}

.mat-expansion-panel-header-title {
  color: var(--%NS%mat-expansion-header-text-color, var(--%NS%mat-sys-on-surface));
}

.mat-expansion-panel-header-title,
.mat-expansion-panel-header-description {
  display: flex;
  flex-grow: 1;
  flex-basis: 0;
  margin-right: 16px;
  align-items: center;
}
[dir=rtl] .mat-expansion-panel-header-title,
[dir=rtl] .mat-expansion-panel-header-description {
  margin-right: 0;
  margin-left: 16px;
}
.mat-expansion-panel-header[aria-disabled=true] .mat-expansion-panel-header-title,
.mat-expansion-panel-header[aria-disabled=true] .mat-expansion-panel-header-description {
  color: inherit;
}

.mat-expansion-panel-header-description {
  flex-grow: 2;
  color: var(--%NS%mat-expansion-header-description-color, var(--%NS%mat-sys-on-surface-variant));
}

.mat-expansion-panel-animations-enabled .mat-expansion-indicator {
  transition: transform 225ms cubic-bezier(0.4, 0, 0.2, 1);
}
.mat-expansion-panel-header.mat-expanded .mat-expansion-indicator {
  transform: rotate(180deg);
}
.mat-expansion-indicator::after {
  border-style: solid;
  border-width: 0 2px 2px 0;
  content: "";
  padding: 3px;
  transform: rotate(45deg);
  vertical-align: middle;
  color: var(--%NS%mat-expansion-header-indicator-color, var(--%NS%mat-sys-on-surface-variant));
  display: var(--%NS%mat-expansion-legacy-header-indicator-display, none);
}
.mat-expansion-indicator svg {
  width: 24px;
  height: 24px;
  margin: 0 -8px;
  vertical-align: middle;
  fill: var(--%NS%mat-expansion-header-indicator-color, var(--%NS%mat-sys-on-surface-variant));
  display: var(--%NS%mat-expansion-header-indicator-display, inline-block);
}

@media (forced-colors: active) {
  .mat-expansion-panel-content {
    border-top: 1px solid;
    border-top-left-radius: 0;
    border-top-right-radius: 0;
  }
}
`],encapsulation:2})})()}return e})(),TS=(()=>{class e{static \u0275fac=function(i){return new(i||e)};static \u0275dir=M({type:e,selectors:[["mat-panel-description"]],hostAttrs:[1,"mat-expansion-panel-header-description"]})}return e})(),kS=(()=>{class e{static \u0275fac=function(i){return new(i||e)};static \u0275dir=M({type:e,selectors:[["mat-panel-title"]],hostAttrs:[1,"mat-expansion-panel-header-title"]})}return e})(),AS=(()=>{class e extends SS{_keyManager;_ownHeaders=new Ot;_headers;hideToggle=!1;displayMode="default";togglePosition="after";ngAfterContentInit(){this._headers.changes.pipe(dt(this._headers)).subscribe(t=>{this._ownHeaders.reset(t.filter(i=>i.panel.accordion===this)),this._ownHeaders.notifyOnChanges()}),this._keyManager=new Pr(this._ownHeaders).withWrap().withHomeAndEnd()}_handleHeaderKeydown(t){this._keyManager.onKeydown(t)}_handleHeaderFocus(t){this._keyManager.updateActiveItem(t)}ngOnDestroy(){super.ngOnDestroy(),this._keyManager?.destroy(),this._ownHeaders.destroy()}static \u0275fac=(()=>{let t;return function(r){return(t||(t=et(e)))(r||e)}})();static \u0275dir=M({type:e,selectors:[["mat-accordion"]],contentQueries:function(i,r,o){if(i&1&&rt(o,Ig,5),i&2){let a;Q(a=X())&&(r._headers=a)}},hostAttrs:[1,"mat-accordion"],hostVars:2,hostBindings:function(i,r){i&2&&Z("mat-accordion-multi",r.multi)},inputs:{hideToggle:[2,"hideToggle","hideToggle",we],displayMode:"displayMode",togglePosition:"togglePosition"},exportAs:["matAccordion"],features:[je([{provide:Eg,useExisting:e}]),_e]})}return e})(),RS=(()=>{class e{static \u0275fac=function(i){return new(i||e)};static \u0275mod=ge({type:e});static \u0275inj=fe({imports:[ct]})}return e})();var OS=(()=>{class e{static \u0275fac=function(i){return new(i||e)};static \u0275mod=ge({type:e});static \u0275inj=fe({imports:[ct]})}return e})();var EO=new _("ListOption"),DO=(()=>{class e{_elementRef=u(W);static \u0275fac=function(i){return new(i||e)};static \u0275dir=M({type:e,selectors:[["","matListItemTitle",""]],hostAttrs:[1,"mat-mdc-list-item-title","mdc-list-item__primary-text"]})}return e})(),IO=(()=>{class e{_elementRef=u(W);static \u0275fac=function(i){return new(i||e)};static \u0275dir=M({type:e,selectors:[["","matListItemLine",""]],hostAttrs:[1,"mat-mdc-list-item-line","mdc-list-item__secondary-text"]})}return e})(),MO=(()=>{class e{static \u0275fac=function(i){return new(i||e)};static \u0275dir=M({type:e,selectors:[["","matListItemMeta",""]],hostAttrs:[1,"mat-mdc-list-item-meta","mdc-list-item__end"]})}return e})(),FS=(()=>{class e{_listOption=u(EO,{optional:!0});_isAlignedAtStart(){return!this._listOption||this._listOption?._getTogglePosition()==="after"}static \u0275fac=function(i){return new(i||e)};static \u0275dir=M({type:e,hostVars:4,hostBindings:function(i,r){i&2&&Z("mdc-list-item__start",r._isAlignedAtStart())("mdc-list-item__end",!r._isAlignedAtStart())}})}return e})(),NO=(()=>{class e extends FS{static \u0275fac=(()=>{let t;return function(r){return(t||(t=et(e)))(r||e)}})();static \u0275dir=M({type:e,selectors:[["","matListItemAvatar",""]],hostAttrs:[1,"mat-mdc-list-item-avatar"],features:[_e]})}return e})(),TO=(()=>{class e extends FS{static \u0275fac=(()=>{let t;return function(r){return(t||(t=et(e)))(r||e)}})();static \u0275dir=M({type:e,selectors:[["","matListItemIcon",""]],hostAttrs:[1,"mat-mdc-list-item-icon"],features:[_e]})}return e})(),kO=new _("MAT_LIST_CONFIG"),Mg=(()=>{class e{_isNonInteractive=!0;get disableRipple(){return this._disableRipple}set disableRipple(t){this._disableRipple=mn(t)}_disableRipple=!1;get disabled(){return this._disabled()}set disabled(t){this._disabled.set(mn(t))}_disabled=A(!1);_defaultOptions=u(kO,{optional:!0});static \u0275fac=function(i){return new(i||e)};static \u0275dir=M({type:e,hostVars:1,hostBindings:function(i,r){i&2&&Ee("aria-disabled",r.disabled)},inputs:{disableRipple:"disableRipple",disabled:"disabled"}})}return e})(),AO=(()=>{class e{_elementRef=u(W);_ngZone=u(q);_listBase=u(Mg,{optional:!0});_platform=u(Ye);_hostElement;_isButtonElement;_noopAnimations=Lt();_avatars;_icons;set lines(t){this._explicitLines=Os(t,null),this._updateItemLines(!1)}_explicitLines=null;get disableRipple(){return this.disabled||this._disableRipple||this._noopAnimations||!!this._listBase?.disableRipple}set disableRipple(t){this._disableRipple=mn(t)}_disableRipple=!1;get disabled(){return this._disabled()||!!this._listBase?.disabled}set disabled(t){this._disabled.set(mn(t))}_disabled=A(!1);_subscriptions=new pe;_rippleRenderer=null;_hasUnscopedTextContent=!1;rippleConfig;get rippleDisabled(){return this.disableRipple||!!this.rippleConfig.disabled}constructor(){u(Xt).load(Hi);let t=u(Ps,{optional:!0});this.rippleConfig=t||{},this._hostElement=this._elementRef.nativeElement,this._isButtonElement=this._hostElement.nodeName.toLowerCase()==="button",this._listBase&&!this._listBase._isNonInteractive&&this._initInteractiveListItem(),this._isButtonElement&&!this._hostElement.hasAttribute("type")&&this._hostElement.setAttribute("type","button")}ngAfterViewInit(){this._monitorProjectedLinesAndTitle(),this._updateItemLines(!0)}ngOnDestroy(){this._subscriptions.unsubscribe(),this._rippleRenderer!==null&&this._rippleRenderer._removeTriggerEvents()}_hasIconOrAvatar(){return!!(this._avatars.length||this._icons.length)}_initInteractiveListItem(){this._hostElement.classList.add("mat-mdc-list-item-interactive"),this._rippleRenderer=new Lr(this,this._ngZone,this._hostElement,this._platform,u(ke)),this._rippleRenderer.setupTriggerEvents(this._hostElement)}_monitorProjectedLinesAndTitle(){this._ngZone.runOutsideAngular(()=>{this._subscriptions.add(ir(this._lines.changes,this._titles.changes).subscribe(()=>this._updateItemLines(!1)))})}_updateItemLines(t){if(!this._lines||!this._titles||!this._unscopedContent)return;t&&this._checkDomForUnscopedTextContent();let i=this._explicitLines??this._inferLinesFromContent(),r=this._unscopedContent.nativeElement;if(this._hostElement.classList.toggle("mat-mdc-list-item-single-line",i<=1),this._hostElement.classList.toggle("mdc-list-item--with-one-line",i<=1),this._hostElement.classList.toggle("mdc-list-item--with-two-lines",i===2),this._hostElement.classList.toggle("mdc-list-item--with-three-lines",i===3),this._hasUnscopedTextContent){let o=this._titles.length===0&&i===1;r.classList.toggle("mdc-list-item__primary-text",o),r.classList.toggle("mdc-list-item__secondary-text",!o)}else r.classList.remove("mdc-list-item__primary-text"),r.classList.remove("mdc-list-item__secondary-text")}_inferLinesFromContent(){let t=this._titles.length+this._lines.length;return this._hasUnscopedTextContent&&(t+=1),t}_checkDomForUnscopedTextContent(){this._hasUnscopedTextContent=Array.from(this._unscopedContent.nativeElement.childNodes).filter(t=>t.nodeType!==t.COMMENT_NODE).some(t=>!!(t.textContent&&t.textContent.trim()))}static \u0275fac=function(i){return new(i||e)};static \u0275dir=M({type:e,contentQueries:function(i,r,o){if(i&1&&rt(o,NO,4)(o,TO,4),i&2){let a;Q(a=X())&&(r._avatars=a),Q(a=X())&&(r._icons=a)}},hostVars:4,hostBindings:function(i,r){i&2&&(Ee("aria-disabled",r.disabled)("disabled",r._isButtonElement&&r.disabled||null),Z("mdc-list-item--disabled",r.disabled))},inputs:{lines:"lines",disableRipple:"disableRipple",disabled:"disabled"}})}return e})();var PS=(()=>{class e extends Mg{static \u0275fac=(()=>{let t;return function(r){return(t||(t=et(e)))(r||e)}})();static \u0275cmp=(function(){let t=["*"];return j({type:e,selectors:[["mat-list"]],hostAttrs:[1,"mat-mdc-list","mat-mdc-list-base","mdc-list"],exportAs:["matList"],features:[je([{provide:Mg,useExisting:e}]),_e],ngContentSelectors:t,decls:1,vars:0,template:function(r,o){r&1&&(Oe(),U(0))},styles:[`.mdc-list {
  margin: 0;
  padding: 8px 0;
  list-style-type: none;
}
.mdc-list:focus {
  outline: none;
}

.mdc-list-item {
  display: flex;
  position: relative;
  justify-content: flex-start;
  overflow: hidden;
  padding: 0;
  align-items: stretch;
  cursor: pointer;
  padding-left: 16px;
  padding-right: 16px;
  background-color: var(--%NS%mat-list-list-item-container-color, transparent);
  border-radius: var(--%NS%mat-list-list-item-container-shape, var(--%NS%mat-sys-corner-none));
}
.mdc-list-item.mdc-list-item--selected {
  background-color: var(--%NS%mat-list-list-item-selected-container-color);
}
.mdc-list-item:focus {
  outline: 0;
}
.mdc-list-item.mdc-list-item--disabled {
  cursor: auto;
}
.mdc-list-item.mdc-list-item--with-one-line {
  height: var(--%NS%mat-list-list-item-one-line-container-height, 48px);
}
.mdc-list-item.mdc-list-item--with-one-line .mdc-list-item__start {
  align-self: center;
  margin-top: 0;
}
.mdc-list-item.mdc-list-item--with-one-line .mdc-list-item__end {
  align-self: center;
  margin-top: 0;
}
.mdc-list-item.mdc-list-item--with-two-lines {
  height: var(--%NS%mat-list-list-item-two-line-container-height, 64px);
}
.mdc-list-item.mdc-list-item--with-two-lines .mdc-list-item__start {
  align-self: flex-start;
  margin-top: 16px;
}
.mdc-list-item.mdc-list-item--with-two-lines .mdc-list-item__end {
  align-self: center;
  margin-top: 0;
}
.mdc-list-item.mdc-list-item--with-three-lines {
  height: var(--%NS%mat-list-list-item-three-line-container-height, 88px);
}
.mdc-list-item.mdc-list-item--with-three-lines .mdc-list-item__start {
  align-self: flex-start;
  margin-top: 16px;
}
.mdc-list-item.mdc-list-item--with-three-lines .mdc-list-item__end {
  align-self: flex-start;
  margin-top: 16px;
}
.mdc-list-item.mdc-list-item--%NS%selected::before, .mdc-list-item.mdc-list-item--%NS%selected:focus::before, .mdc-list-item:not(.mdc-list-item--selected):focus::before {
  position: absolute;
  box-sizing: border-box;
  width: 100%;
  height: 100%;
  top: 0;
  left: 0;
  content: "";
  pointer-events: none;
}

a.mdc-list-item {
  color: inherit;
  text-decoration: none;
}

.mdc-list-item__start {
  fill: currentColor;
  flex-shrink: 0;
  pointer-events: none;
}
.mdc-list-item--with-leading-icon .mdc-list-item__start {
  color: var(--%NS%mat-list-list-item-leading-icon-color, var(--%NS%mat-sys-on-surface-variant));
  width: var(--%NS%mat-list-list-item-leading-icon-size, 24px);
  height: var(--%NS%mat-list-list-item-leading-icon-size, 24px);
  margin-left: 16px;
  margin-right: 32px;
}
[dir=rtl] .mdc-list-item--with-leading-icon .mdc-list-item__start {
  margin-left: 32px;
  margin-right: 16px;
}
.mdc-list-item--%NS%with-leading-icon:hover .mdc-list-item__start {
  color: var(--%NS%mat-list-list-item-hover-leading-icon-color);
}
.mdc-list-item--with-leading-avatar .mdc-list-item__start {
  width: var(--%NS%mat-list-list-item-leading-avatar-size, 40px);
  height: var(--%NS%mat-list-list-item-leading-avatar-size, 40px);
  margin-left: 16px;
  margin-right: 16px;
  border-radius: 50%;
}
.mdc-list-item--with-leading-avatar .mdc-list-item__start, [dir=rtl] .mdc-list-item--with-leading-avatar .mdc-list-item__start {
  margin-left: 16px;
  margin-right: 16px;
  border-radius: 50%;
}

.mdc-list-item__end {
  flex-shrink: 0;
  pointer-events: none;
}
.mdc-list-item--with-trailing-meta .mdc-list-item__end {
  font-family: var(--%NS%mat-list-list-item-trailing-supporting-text-font, var(--%NS%mat-sys-label-small-font));
  line-height: var(--%NS%mat-list-list-item-trailing-supporting-text-line-height, var(--%NS%mat-sys-label-small-line-height));
  font-size: var(--%NS%mat-list-list-item-trailing-supporting-text-size, var(--%NS%mat-sys-label-small-size));
  font-weight: var(--%NS%mat-list-list-item-trailing-supporting-text-weight, var(--%NS%mat-sys-label-small-weight));
  letter-spacing: var(--%NS%mat-list-list-item-trailing-supporting-text-tracking, var(--%NS%mat-sys-label-small-tracking));
}
.mdc-list-item--with-trailing-icon .mdc-list-item__end {
  color: var(--%NS%mat-list-list-item-trailing-icon-color, var(--%NS%mat-sys-on-surface-variant));
  width: var(--%NS%mat-list-list-item-trailing-icon-size, 24px);
  height: var(--%NS%mat-list-list-item-trailing-icon-size, 24px);
}
.mdc-list-item--%NS%with-trailing-icon:hover .mdc-list-item__end {
  color: var(--%NS%mat-list-list-item-hover-trailing-icon-color);
}
.mdc-list-item.mdc-list-item--with-trailing-meta .mdc-list-item__end {
  color: var(--%NS%mat-list-list-item-trailing-supporting-text-color, var(--%NS%mat-sys-on-surface-variant));
}
.mdc-list-item--selected.mdc-list-item--with-trailing-icon .mdc-list-item__end {
  color: var(--%NS%mat-list-list-item-selected-trailing-icon-color, var(--%NS%mat-sys-primary));
}

.mdc-list-item__content {
  text-overflow: ellipsis;
  white-space: nowrap;
  overflow: hidden;
  align-self: center;
  flex: 1;
  pointer-events: none;
}
.mdc-list-item--with-two-lines .mdc-list-item__content, .mdc-list-item--with-three-lines .mdc-list-item__content {
  align-self: stretch;
}

.mdc-list-item__primary-text {
  text-overflow: ellipsis;
  white-space: nowrap;
  overflow: hidden;
  color: var(--%NS%mat-list-list-item-label-text-color, var(--%NS%mat-sys-on-surface));
  font-family: var(--%NS%mat-list-list-item-label-text-font, var(--%NS%mat-sys-body-large-font));
  line-height: var(--%NS%mat-list-list-item-label-text-line-height, var(--%NS%mat-sys-body-large-line-height));
  font-size: var(--%NS%mat-list-list-item-label-text-size, var(--%NS%mat-sys-body-large-size));
  font-weight: var(--%NS%mat-list-list-item-label-text-weight, var(--%NS%mat-sys-body-large-weight));
  letter-spacing: var(--%NS%mat-list-list-item-label-text-tracking, var(--%NS%mat-sys-body-large-tracking));
}
.mdc-list-item:hover .mdc-list-item__primary-text {
  color: var(--%NS%mat-list-list-item-hover-label-text-color, var(--%NS%mat-sys-on-surface));
}
.mdc-list-item:focus .mdc-list-item__primary-text {
  color: var(--%NS%mat-list-list-item-focus-label-text-color, var(--%NS%mat-sys-on-surface));
}
.mdc-list-item--with-two-lines .mdc-list-item__primary-text, .mdc-list-item--with-three-lines .mdc-list-item__primary-text {
  display: block;
  margin-top: 0;
  line-height: normal;
  margin-bottom: -20px;
}
.mdc-list-item--with-two-lines .mdc-list-item__primary-text::before, .mdc-list-item--with-three-lines .mdc-list-item__primary-text::before {
  display: inline-block;
  width: 0;
  height: 28px;
  content: "";
  vertical-align: 0;
}
.mdc-list-item--with-two-lines .mdc-list-item__primary-text::after, .mdc-list-item--with-three-lines .mdc-list-item__primary-text::after {
  display: inline-block;
  width: 0;
  height: 20px;
  content: "";
  vertical-align: -20px;
}

.mdc-list-item__secondary-text {
  text-overflow: ellipsis;
  white-space: nowrap;
  overflow: hidden;
  display: block;
  margin-top: 0;
  color: var(--%NS%mat-list-list-item-supporting-text-color, var(--%NS%mat-sys-on-surface-variant));
  font-family: var(--%NS%mat-list-list-item-supporting-text-font, var(--%NS%mat-sys-body-medium-font));
  line-height: var(--%NS%mat-list-list-item-supporting-text-line-height, var(--%NS%mat-sys-body-medium-line-height));
  font-size: var(--%NS%mat-list-list-item-supporting-text-size, var(--%NS%mat-sys-body-medium-size));
  font-weight: var(--%NS%mat-list-list-item-supporting-text-weight, var(--%NS%mat-sys-body-medium-weight));
  letter-spacing: var(--%NS%mat-list-list-item-supporting-text-tracking, var(--%NS%mat-sys-body-medium-tracking));
}
.mdc-list-item__secondary-text::before {
  display: inline-block;
  width: 0;
  height: 20px;
  content: "";
  vertical-align: 0;
}
.mdc-list-item--with-three-lines .mdc-list-item__secondary-text {
  white-space: normal;
  line-height: 20px;
}
.mdc-list-item--with-overline .mdc-list-item__secondary-text {
  white-space: nowrap;
  line-height: auto;
}

.mdc-list-item--with-leading-radio.mdc-list-item,
.mdc-list-item--with-leading-checkbox.mdc-list-item,
.mdc-list-item--with-leading-icon.mdc-list-item,
.mdc-list-item--with-leading-avatar.mdc-list-item {
  padding-left: 0;
  padding-right: 16px;
}
[dir=rtl] .mdc-list-item--with-leading-radio.mdc-list-item,
[dir=rtl] .mdc-list-item--with-leading-checkbox.mdc-list-item,
[dir=rtl] .mdc-list-item--with-leading-icon.mdc-list-item,
[dir=rtl] .mdc-list-item--with-leading-avatar.mdc-list-item {
  padding-left: 16px;
  padding-right: 0;
}
.mdc-list-item--with-leading-radio.mdc-list-item--with-two-lines .mdc-list-item__primary-text,
.mdc-list-item--with-leading-checkbox.mdc-list-item--with-two-lines .mdc-list-item__primary-text,
.mdc-list-item--with-leading-icon.mdc-list-item--with-two-lines .mdc-list-item__primary-text,
.mdc-list-item--with-leading-avatar.mdc-list-item--with-two-lines .mdc-list-item__primary-text {
  display: block;
  margin-top: 0;
  line-height: normal;
  margin-bottom: -20px;
}
.mdc-list-item--with-leading-radio.mdc-list-item--with-two-lines .mdc-list-item__primary-text::before,
.mdc-list-item--with-leading-checkbox.mdc-list-item--with-two-lines .mdc-list-item__primary-text::before,
.mdc-list-item--with-leading-icon.mdc-list-item--with-two-lines .mdc-list-item__primary-text::before,
.mdc-list-item--with-leading-avatar.mdc-list-item--with-two-lines .mdc-list-item__primary-text::before {
  display: inline-block;
  width: 0;
  height: 32px;
  content: "";
  vertical-align: 0;
}
.mdc-list-item--with-leading-radio.mdc-list-item--with-two-lines .mdc-list-item__primary-text::after,
.mdc-list-item--with-leading-checkbox.mdc-list-item--with-two-lines .mdc-list-item__primary-text::after,
.mdc-list-item--with-leading-icon.mdc-list-item--with-two-lines .mdc-list-item__primary-text::after,
.mdc-list-item--with-leading-avatar.mdc-list-item--with-two-lines .mdc-list-item__primary-text::after {
  display: inline-block;
  width: 0;
  height: 20px;
  content: "";
  vertical-align: -20px;
}
.mdc-list-item--with-leading-radio.mdc-list-item--with-two-lines.mdc-list-item--with-trailing-meta .mdc-list-item__end,
.mdc-list-item--with-leading-checkbox.mdc-list-item--with-two-lines.mdc-list-item--with-trailing-meta .mdc-list-item__end,
.mdc-list-item--with-leading-icon.mdc-list-item--with-two-lines.mdc-list-item--with-trailing-meta .mdc-list-item__end,
.mdc-list-item--with-leading-avatar.mdc-list-item--with-two-lines.mdc-list-item--with-trailing-meta .mdc-list-item__end {
  display: block;
  margin-top: 0;
  line-height: normal;
}
.mdc-list-item--with-leading-radio.mdc-list-item--with-two-lines.mdc-list-item--with-trailing-meta .mdc-list-item__end::before,
.mdc-list-item--with-leading-checkbox.mdc-list-item--with-two-lines.mdc-list-item--with-trailing-meta .mdc-list-item__end::before,
.mdc-list-item--with-leading-icon.mdc-list-item--with-two-lines.mdc-list-item--with-trailing-meta .mdc-list-item__end::before,
.mdc-list-item--with-leading-avatar.mdc-list-item--with-two-lines.mdc-list-item--with-trailing-meta .mdc-list-item__end::before {
  display: inline-block;
  width: 0;
  height: 32px;
  content: "";
  vertical-align: 0;
}

.mdc-list-item--with-trailing-icon.mdc-list-item, [dir=rtl] .mdc-list-item--with-trailing-icon.mdc-list-item {
  padding-left: 0;
  padding-right: 0;
}
.mdc-list-item--with-trailing-icon .mdc-list-item__end {
  margin-left: 16px;
  margin-right: 16px;
}

.mdc-list-item--with-trailing-meta.mdc-list-item {
  padding-left: 16px;
  padding-right: 0;
}
[dir=rtl] .mdc-list-item--with-trailing-meta.mdc-list-item {
  padding-left: 0;
  padding-right: 16px;
}
.mdc-list-item--with-trailing-meta .mdc-list-item__end {
  -webkit-user-select: none;
  user-select: none;
  margin-left: 28px;
  margin-right: 16px;
}
[dir=rtl] .mdc-list-item--with-trailing-meta .mdc-list-item__end {
  margin-left: 16px;
  margin-right: 28px;
}
.mdc-list-item--with-trailing-meta.mdc-list-item--with-three-lines .mdc-list-item__end, .mdc-list-item--with-trailing-meta.mdc-list-item--with-two-lines .mdc-list-item__end {
  display: block;
  line-height: normal;
  align-self: flex-start;
  margin-top: 0;
}
.mdc-list-item--with-trailing-meta.mdc-list-item--with-three-lines .mdc-list-item__end::before, .mdc-list-item--with-trailing-meta.mdc-list-item--with-two-lines .mdc-list-item__end::before {
  display: inline-block;
  width: 0;
  height: 28px;
  content: "";
  vertical-align: 0;
}

.mdc-list-item--with-leading-radio .mdc-list-item__start,
.mdc-list-item--with-leading-checkbox .mdc-list-item__start {
  margin-left: 8px;
  margin-right: 24px;
}
[dir=rtl] .mdc-list-item--with-leading-radio .mdc-list-item__start,
[dir=rtl] .mdc-list-item--with-leading-checkbox .mdc-list-item__start {
  margin-left: 24px;
  margin-right: 8px;
}
.mdc-list-item--with-leading-radio.mdc-list-item--with-two-lines .mdc-list-item__start,
.mdc-list-item--with-leading-checkbox.mdc-list-item--with-two-lines .mdc-list-item__start {
  align-self: flex-start;
  margin-top: 8px;
}

.mdc-list-item--with-trailing-radio.mdc-list-item,
.mdc-list-item--with-trailing-checkbox.mdc-list-item {
  padding-left: 16px;
  padding-right: 0;
}
[dir=rtl] .mdc-list-item--with-trailing-radio.mdc-list-item,
[dir=rtl] .mdc-list-item--with-trailing-checkbox.mdc-list-item {
  padding-left: 0;
  padding-right: 16px;
}
.mdc-list-item--with-trailing-radio.mdc-list-item--with-leading-icon, .mdc-list-item--with-trailing-radio.mdc-list-item--with-leading-avatar,
.mdc-list-item--with-trailing-checkbox.mdc-list-item--with-leading-icon,
.mdc-list-item--with-trailing-checkbox.mdc-list-item--with-leading-avatar {
  padding-left: 0;
}
[dir=rtl] .mdc-list-item--with-trailing-radio.mdc-list-item--with-leading-icon, [dir=rtl] .mdc-list-item--with-trailing-radio.mdc-list-item--with-leading-avatar,
[dir=rtl] .mdc-list-item--with-trailing-checkbox.mdc-list-item--with-leading-icon,
[dir=rtl] .mdc-list-item--with-trailing-checkbox.mdc-list-item--with-leading-avatar {
  padding-right: 0;
}
.mdc-list-item--with-trailing-radio .mdc-list-item__end,
.mdc-list-item--with-trailing-checkbox .mdc-list-item__end {
  margin-left: 24px;
  margin-right: 8px;
}
[dir=rtl] .mdc-list-item--with-trailing-radio .mdc-list-item__end,
[dir=rtl] .mdc-list-item--with-trailing-checkbox .mdc-list-item__end {
  margin-left: 8px;
  margin-right: 24px;
}
.mdc-list-item--with-trailing-radio.mdc-list-item--with-three-lines .mdc-list-item__end,
.mdc-list-item--with-trailing-checkbox.mdc-list-item--with-three-lines .mdc-list-item__end {
  align-self: flex-start;
  margin-top: 8px;
}

.mdc-list-group__subheader {
  margin: 0.75rem 16px;
}

.mdc-list-item--disabled .mdc-list-item__start,
.mdc-list-item--disabled .mdc-list-item__content,
.mdc-list-item--disabled .mdc-list-item__end {
  opacity: 1;
}
.mdc-list-item--disabled .mdc-list-item__primary-text,
.mdc-list-item--disabled .mdc-list-item__secondary-text {
  opacity: var(--%NS%mat-list-list-item-disabled-label-text-opacity, 0.3);
}
.mdc-list-item--disabled.mdc-list-item--with-leading-icon .mdc-list-item__start {
  color: var(--%NS%mat-list-list-item-disabled-leading-icon-color, var(--%NS%mat-sys-on-surface));
  opacity: var(--%NS%mat-list-list-item-disabled-leading-icon-opacity, 0.38);
}
.mdc-list-item--disabled.mdc-list-item--with-trailing-icon .mdc-list-item__end {
  color: var(--%NS%mat-list-list-item-disabled-trailing-icon-color, var(--%NS%mat-sys-on-surface));
  opacity: var(--%NS%mat-list-list-item-disabled-trailing-icon-opacity, 0.38);
}

.mat-mdc-list-item.mat-mdc-list-item-both-leading-and-trailing, [dir=rtl] .mat-mdc-list-item.mat-mdc-list-item-both-leading-and-trailing {
  padding-left: 0;
  padding-right: 0;
}

.mdc-list-item.mdc-list-item--disabled .mdc-list-item__primary-text {
  color: var(--%NS%mat-list-list-item-disabled-label-text-color, var(--%NS%mat-sys-on-surface));
}

.mdc-list-item:hover::before {
  background-color: var(--%NS%mat-list-list-item-hover-state-layer-color, var(--%NS%mat-sys-on-surface));
  opacity: var(--%NS%mat-list-list-item-hover-state-layer-opacity, var(--%NS%mat-sys-hover-state-layer-opacity));
}

.mdc-list-item.mdc-list-item--%NS%disabled::before {
  background-color: var(--%NS%mat-list-list-item-disabled-state-layer-color, var(--%NS%mat-sys-on-surface));
  opacity: var(--%NS%mat-list-list-item-disabled-state-layer-opacity, var(--%NS%mat-sys-focus-state-layer-opacity));
}

.mdc-list-item:focus::before {
  background-color: var(--%NS%mat-list-list-item-focus-state-layer-color, var(--%NS%mat-sys-on-surface));
  opacity: var(--%NS%mat-list-list-item-focus-state-layer-opacity, var(--%NS%mat-sys-focus-state-layer-opacity));
}

.mdc-list-item--disabled .mdc-radio,
.mdc-list-item--disabled .mdc-checkbox {
  opacity: var(--%NS%mat-list-list-item-disabled-label-text-opacity, 0.3);
}

.mdc-list-item--with-leading-avatar .mat-mdc-list-item-avatar {
  border-radius: var(--%NS%mat-list-list-item-leading-avatar-shape, var(--%NS%mat-sys-corner-full));
  background-color: var(--%NS%mat-list-list-item-leading-avatar-color, var(--%NS%mat-sys-primary-container));
}

.mat-mdc-list-item-icon {
  font-size: var(--%NS%mat-list-list-item-leading-icon-size, 24px);
}

@media (forced-colors: active) {
  a.mdc-list-item--%NS%activated::after {
    content: "";
    position: absolute;
    top: 50%;
    right: 16px;
    transform: translateY(-50%);
    width: 10px;
    height: 0;
    border-bottom: solid 10px;
    border-radius: 10px;
  }
  a.mdc-list-item--activated [dir=rtl]::after {
    right: auto;
    left: 16px;
  }
}

.mat-mdc-list-base {
  display: block;
}
.mat-mdc-list-base .mdc-list-item__start,
.mat-mdc-list-base .mdc-list-item__end,
.mat-mdc-list-base .mdc-list-item__content {
  pointer-events: auto;
}

.mat-mdc-list-item,
.mat-mdc-list-option {
  width: 100%;
  box-sizing: border-box;
  -webkit-tap-highlight-color: transparent;
}
.mat-mdc-list-item:not(.mat-mdc-list-item-interactive),
.mat-mdc-list-option:not(.mat-mdc-list-item-interactive) {
  cursor: default;
}
.mat-mdc-list-item .mat-divider-inset,
.mat-mdc-list-option .mat-divider-inset {
  position: absolute;
  left: 0;
  right: 0;
  bottom: 0;
}
.mat-mdc-list-item .mat-mdc-list-item-avatar ~ .mat-divider-inset,
.mat-mdc-list-option .mat-mdc-list-item-avatar ~ .mat-divider-inset {
  margin-left: 72px;
}
[dir=rtl] .mat-mdc-list-item .mat-mdc-list-item-avatar ~ .mat-divider-inset,
[dir=rtl] .mat-mdc-list-option .mat-mdc-list-item-avatar ~ .mat-divider-inset {
  margin-right: 72px;
}

.mat-mdc-list-item-interactive::before {
  top: 0;
  left: 0;
  right: 0;
  bottom: 0;
  position: absolute;
  content: "";
  opacity: 0;
  pointer-events: none;
  border-radius: inherit;
}

.mat-mdc-list-item > .mat-focus-indicator {
  top: 0;
  left: 0;
  right: 0;
  bottom: 0;
  position: absolute;
  pointer-events: none;
}
.mat-mdc-list-item:focus-visible > .mat-focus-indicator::before {
  content: "";
}

.mat-mdc-list-item.mdc-list-item--with-three-lines .mat-mdc-list-item-line.mdc-list-item__secondary-text {
  white-space: nowrap;
  line-height: normal;
}
.mat-mdc-list-item.mdc-list-item--with-three-lines .mat-mdc-list-item-unscoped-content.mdc-list-item__secondary-text {
  display: -webkit-box;
  -webkit-box-orient: vertical;
  -webkit-line-clamp: 2;
}

mat-action-list button {
  background: none;
  color: inherit;
  border: none;
  font: inherit;
  outline: inherit;
  -webkit-tap-highlight-color: transparent;
  text-align: start;
}
mat-action-list button::-moz-focus-inner {
  border: 0;
}

.mdc-list-item--with-leading-icon .mdc-list-item__start {
  margin-inline-start: var(--%NS%mat-list-list-item-leading-icon-start-space, 16px);
  margin-inline-end: var(--%NS%mat-list-list-item-leading-icon-end-space, 16px);
}

.mat-mdc-nav-list .mat-mdc-list-item {
  border-radius: var(--%NS%mat-list-active-indicator-shape, var(--%NS%mat-sys-corner-full));
  --%NS%mat-focus-indicator-border-radius: var(--%NS%mat-list-active-indicator-shape, var(--%NS%mat-sys-corner-full));
}
.mat-mdc-nav-list .mat-mdc-list-item.mdc-list-item--activated {
  background-color: var(--%NS%mat-list-active-indicator-color, var(--%NS%mat-sys-secondary-container));
}
`],encapsulation:2})})()}return e})(),LS=(()=>{class e extends AO{_lines;_titles;_meta;_unscopedContent;_itemText;get activated(){return this._activated}set activated(t){this._activated=mn(t)}_activated=!1;_getAriaCurrent(){return this._hostElement.nodeName==="A"&&this._activated?"page":null}_hasBothLeadingAndTrailing(){return this._meta.length!==0&&(this._avatars.length!==0||this._icons.length!==0)}static \u0275fac=(()=>{let t;return function(r){return(t||(t=et(e)))(r||e)}})();static \u0275cmp=(function(){let t=["unscopedContent"],i=["text"],r=[[["","matListItemAvatar",""],["","matListItemIcon",""]],[["","matListItemTitle",""]],[["","matListItemLine",""]],"*",[["","matListItemMeta",""]],[["mat-divider"]]];return j({type:e,selectors:[["mat-list-item"],["a","mat-list-item",""],["button","mat-list-item",""]],contentQueries:function(s,l,c){if(s&1&&rt(c,IO,5)(c,DO,5)(c,MO,5),s&2){let d;Q(d=X())&&(l._lines=d),Q(d=X())&&(l._titles=d),Q(d=X())&&(l._meta=d)}},viewQuery:function(s,l){if(s&1&&Wt(t,5)(i,5),s&2){let c;Q(c=X())&&(l._unscopedContent=c.first),Q(c=X())&&(l._itemText=c.first)}},hostAttrs:[1,"mat-mdc-list-item","mdc-list-item"],hostVars:13,hostBindings:function(s,l){s&2&&(Ee("aria-current",l._getAriaCurrent()),Z("mdc-list-item--activated",l.activated)("mdc-list-item--with-leading-avatar",l._avatars.length!==0)("mdc-list-item--with-leading-icon",l._icons.length!==0)("mdc-list-item--with-trailing-meta",l._meta.length!==0)("mat-mdc-list-item-both-leading-and-trailing",l._hasBothLeadingAndTrailing())("_mat-animation-noopable",l._noopAnimations))},inputs:{activated:"activated"},exportAs:["matListItem"],features:[_e],ngContentSelectors:["[matListItemAvatar],[matListItemIcon]","[matListItemTitle]","[matListItemLine]","*","[matListItemMeta]","mat-divider"],decls:10,vars:0,consts:[["unscopedContent",""],[1,"mdc-list-item__content"],[1,"mat-mdc-list-item-unscoped-content",3,"cdkObserveContent"],[1,"mat-focus-indicator"]],template:function(s,l){s&1&&(Oe(r),U(0),b(1,"span",1),U(2,1),U(3,2),b(4,"span",2,0),be("cdkObserveContent",function(){return l._updateItemLines(!0)}),U(6,3),y()(),U(7,4),U(8,5),He(9,"div",3))},dependencies:[m0],encapsulation:2})})()}return e})();var jS=(()=>{class e{static \u0275fac=function(i){return new(i||e)};static \u0275mod=ge({type:e});static \u0275inj=fe({imports:[ct,OS]})}return e})();var Ks=class e{transform(n){return"["+n.join("], [")+"]"}static \u0275fac=function(t){return new(t||e)};static \u0275pipe=Xa({name:"niceDisplayImpure",type:e,pure:!1})};var Xo=class e{saveAs(n,t){let i=window.URL.createObjectURL(n),r=document.createElement("a");r.href=i,r.download=t,r.click(),window.URL.revokeObjectURL(i)}doAllocationParsing(n,t){console.log("allocation parsing started");let i=n.length,r=t?.numberOfParticipants;return i!=r?`Email parsing failed. Expected ${r} participants, got ${i}`:t?.matching?.map(s=>s.map(l=>l.map(c=>n[c])))}static \u0275fac=function(t){return new(t||e)};static \u0275prov=T({token:e,factory:e.\u0275fac})};var OO=e=>["/parse",e];function FO(e,n){if(e&1&&(b(0,"mat-list-item",7),x(1),ts(2,"niceDisplayImpure"),y()),e&2){let t=n.$implicit,i=n.$index;C(),Yc("Round ",i+1,": ",ns(2,2,t))}}function PO(e,n){if(e&1){let t=Pn();b(0,"mat-expansion-panel",5),be("opened",function(){let r=St(t).$index,o=le();return Ct(o.setStep(r))}),b(1,"mat-expansion-panel-header")(2,"mat-panel-title"),x(3),y(),b(4,"mat-panel-description"),x(5),y()(),b(6,"mat-list",6),Oi(7,FO,3,4,"mat-list-item",7,Gc),y(),b(9,"mat-action-row")(10,"button",8),be("click",function(){let r=St(t).$implicit,o=le();return Ct(o.downloadAllocation(r))}),x(11,"Download this allocation"),y(),b(12,"a",9),x(13,"Parse email addresses"),y()()()}if(e&2){let t=n.$implicit,i=n.$index,r=le();K("expanded",r.step()===i),C(3),Ln(" #",i+1," "),C(2),Ln(" ",t.display," "),C(2),Fi(t.matching),C(5),K("routerLink",Pi(4,OO,t.id))}}function LO(e,n){e&1&&(b(0,"p"),x(1,"We have no allocations for those specifications, try changing the parameters above."),y())}var Du=class e{allocationList=Kt.required();numberOfParticipants=Kt.required();searchCleared=xx();allocationParsingService=u(Xo);step=A(-1);setStep(n){this.step.set(n)}nextStep(){this.step.update(n=>n+1)}prevStep(){this.step.update(n=>n-1)}onClearSearch(){this.searchCleared.emit()}downloadAllocation(n){let t=new Blob([JSON.stringify(n.matching)],{type:"application/json"});this.allocationParsingService.saveAs(t,`allocation${n.id}.txt`)}static \u0275fac=function(t){return new(t||e)};static \u0275cmp=j({type:e,selectors:[["app-allocation-results"]],inputs:{allocationList:[1,"allocationList"],numberOfParticipants:[1,"numberOfParticipants"]},outputs:{searchCleared:"searchCleared"},features:[je([Ks])],decls:11,vars:2,consts:[["appearance","outlined",1,"results-card"],[1,"results-accordion"],["hideToggle","",3,"expanded"],["align","start"],["matButton","filled",1,"clear-results-button",3,"click"],["hideToggle","",3,"opened","expanded"],["role","list"],["role","listitem",1,"rounds-display"],["matButton","filled",3,"click"],["matButton","filled",3,"routerLink"]],template:function(t,i){t&1&&(b(0,"mat-card",0)(1,"mat-card-header")(2,"mat-card-title"),x(3),y()(),b(4,"mat-accordion",1),Oi(5,PO,14,6,"mat-expansion-panel",2,Gc,!1,LO,2,0,"p"),b(8,"mat-card-actions",3)(9,"button",4),be("click",function(){return i.onClearSearch()}),x(10,"Clear Search"),y()()()()),t&2&&(C(3),Ln("Matching Allocations for ",i.numberOfParticipants()," participants"),C(2),Fi(i.allocationList()))},dependencies:[RS,AS,Dg,NS,Ig,kS,TS,jS,PS,LS,$i,En,Su,yu,xu,wu,_u,Hn,Ks],styles:[".results-card[_ngcontent-%COMP%]{--%NS%mat-card-outlined-container-color: var(--%NS%mat-sys-primary-container)}mat-card-title[_ngcontent-%COMP%]{margin-bottom:16px}.rounds-display[_ngcontent-%COMP%]{text-overflow:clip;overflow:auto}.results-card[_ngcontent-%COMP%]{padding:10px 16px;margin:10px 0}h3[_ngcontent-%COMP%]{font-weight:500}.clear-results-button[_ngcontent-%COMP%]{margin:10px 0 0}"],changeDetection:1})};var Jo=class{id;numberOfParticipants;numberOfRounds;display;matching;constructor(n){this.id=n.id,this.numberOfParticipants=n.num_participants,this.numberOfRounds=n.num_rounds,this.matching=JSON.parse(n.matching),this.display=`${this.numberOfParticipants} participants for ${this.numberOfRounds} rounds`}display_matching(){return JSON.stringify(this.matching)}display_matching2(){var n=this.matching.map(t=>{t.join(" ")});return console.log(n),`[
`+n.join(" - ")+`
]`}};var ea=class e{url="https://breakoutroom.pythonanywhere.com/allocate";getAllocationsByParticipants(n){return ve(this,null,function*(){return(yield(yield(yield fetch(`${this.url}/raw/${n}`)).json()).allocations)??{}})}getAllocationById(n){return ve(this,null,function*(){return(yield(yield fetch(`${this.url}/raw_id/${n}`)).json())??{}})}submitEmailAddresses(n){console.log(`Email addresses received: emails: ${n}.`)}static \u0275fac=function(t){return new(t||e)};static \u0275prov=T({token:e,factory:e.\u0275fac})};function jO(e,n){if(e&1){let t=Pn();b(0,"app-allocation-results",10,1),be("searchCleared",function(){St(t);let r=le();return Ct(r.clearSearch(r.searchAttempted))}),y()}if(e&2){let t=le();K("allocationList",t.filteredAllocationList)("numberOfParticipants",t.participantsRequested)}}var Iu=class e{allocatingService=u(ea);changeDetectorRef=u($e);allocations;filteredAllocationList;participantsRequested;searchAttempted=!1;constructor(){this.allocations=[],this.filteredAllocationList=this.allocations,this.participantsRequested=0}filterResults(n){if(!n){this.filteredAllocationList=[];return}this.participantsRequested=parseInt(n),this.allocatingService.getAllocationsByParticipants(this.participantsRequested).then(t=>{this.filteredAllocationList=t.map(i=>new Jo(i)),this.searchAttempted=!0,this.changeDetectorRef.markForCheck()})}clearSearch(n){this.searchAttempted=!1}static \u0275fac=function(t){return new(t||e)};static \u0275cmp=j({type:e,selectors:[["app-breakout-rooms"]],decls:18,vars:1,consts:[["participants",""],["allocResults",""],["appearance","outlined",1,"query-card"],[1,"participants-form"],[1,"participants-width"],["matInput","","type","number","placeholder","Ex. 10",3,"keyup.enter"],["matInput","","type","number","placeholder","Ex. 3",3,"keyup.enter"],["align","start"],["matButton","filled",3,"click"],[3,"allocationList","numberOfParticipants"],[3,"searchCleared","allocationList","numberOfParticipants"]],template:function(t,i){if(t&1){let r=Pn();b(0,"mat-card",2)(1,"mat-card-header")(2,"mat-card-title"),x(3,"Your requirements"),y()(),b(4,"form",3)(5,"mat-form-field",4)(6,"mat-label"),x(7,"Participants"),y(),b(8,"input",5,0),be("keyup.enter",function(){St(r);let a=yt(9);return Ct(i.filterResults(a.value))}),y()(),b(10,"mat-form-field",4)(11,"mat-label"),x(12,"Number of Rounds (Optional) "),y(),b(13,"input",6),be("keyup.enter",function(){St(r);let a=yt(9);return Ct(i.filterResults(a.value))}),y()()(),b(14,"mat-card-actions",7)(15,"button",8),be("click",function(){St(r);let a=yt(9);return Ct(i.filterResults(a.value))}),x(16,"Find Allocations"),y()()(),de(17,jO,2,2,"app-allocation-results",9)}t&2&&(C(17),ue(i.searchAttempted?17:-1))},dependencies:[Du,rS,pu,fu,Hs,Vr,Zo,jr,vu,bu,$i,En,Su,yu,xu,wu,_u],styles:[".query-card[_ngcontent-%COMP%]{--%NS%mat-card-outlined-container-color: aliceblue}mat-card-title[_ngcontent-%COMP%]{margin-bottom:16px}.query-card[_ngcontent-%COMP%]{padding:10px 16px}.participants-width[_ngcontent-%COMP%]{width:100%}h3[_ngcontent-%COMP%]{font-weight:500}.clear-results-button[_ngcontent-%COMP%]{margin:16px 0 10px}"],changeDetection:1})};var Ng=(()=>{class e{_elementRef=u(W);focus(){this._elementRef.nativeElement.focus()}static \u0275fac=function(i){return new(i||e)};static \u0275dir=M({type:e,selectors:[["","cdkStepHeader",""]],hostAttrs:["role","tab"]})}return e})(),Tg=(()=>{class e{template=u(Et);static \u0275fac=function(i){return new(i||e)};static \u0275dir=M({type:e,selectors:[["","cdkStepLabel",""]]})}return e})();var Br={NUMBER:"number",EDIT:"edit",DONE:"done",ERROR:"error"},VO=new _("STEPPER_GLOBAL_OPTIONS"),Mu=(()=>{class e{_stepperOptions;_stepper=u(ta);_displayDefaultIndicatorType;stepLabel;_childForms;content;stepControl;get interacted(){return this._interacted()}set interacted(t){this._interacted.set(t)}_interacted=A(!1);interactedStream=new te;label;errorMessage;ariaLabel;ariaLabelledby;get state(){return this._state()}set state(t){this._state.set(t)}_state=A(void 0);get editable(){return this._editable()}set editable(t){this._editable.set(t)}_editable=A(!0);optional=!1;get completed(){let t=this._completedOverride(),i=this._interacted();return t??(i&&(!this.stepControl||BO(this.stepControl)))}set completed(t){this._completedOverride.set(t)}_completedOverride=A(null);index=A(-1);isSelected=tt(()=>this._stepper.selectedIndex===this.index());indicatorType=tt(()=>{let t=this.isSelected(),i=this.completed,r=this._state()??Br.NUMBER,o=this._editable();return this._showError()&&this.hasError&&!t?Br.ERROR:this._displayDefaultIndicatorType?!i||t?Br.NUMBER:o?Br.EDIT:Br.DONE:i&&!t?Br.DONE:i&&t?r:o&&t?Br.EDIT:r});isNavigable=tt(()=>{let t=this.isSelected();return this.completed||t||!this._stepper.linear});get hasError(){let t=this._customError();return t??this._getDefaultError()}set hasError(t){this._customError.set(t)}_customError=A(null);_getDefaultError(){return this.interacted&&!!this.stepControl&&VS(this.stepControl)}constructor(){let t=u(VO,{optional:!0});this._stepperOptions=t||{},this._displayDefaultIndicatorType=this._stepperOptions.displayDefaultIndicatorType!==!1}select(){this._stepper.selected=this}reset(){this._interacted.set(!1),this._completedOverride()!=null&&this._completedOverride.set(!1),this._customError()!=null&&this._customError.set(!1),this.stepControl&&(this._childForms?.forEach(t=>t.resetForm?.()),UO(this.stepControl))}ngOnChanges(){this._stepper._stateChanged()}_markAsInteracted(){this._interacted()||(this._interacted.set(!0),this.interactedStream.emit(this))}_showError(){return this._stepperOptions.showError??this._customError()!=null}static \u0275fac=function(i){return new(i||e)};static \u0275cmp=(function(){let t=["*"];function i(r,o){r&1&&U(0)}return j({type:e,selectors:[["cdk-step"]],contentQueries:function(o,a,s){if(o&1&&rt(s,Tg,5)(s,$n,5),o&2){let l;Q(l=X())&&(a.stepLabel=l.first),Q(l=X())&&(a._childForms=l)}},viewQuery:function(o,a){if(o&1&&Wt(Et,7),o&2){let s;Q(s=X())&&(a.content=s.first)}},inputs:{stepControl:"stepControl",label:"label",errorMessage:"errorMessage",ariaLabel:[0,"aria-label","ariaLabel"],ariaLabelledby:[0,"aria-labelledby","ariaLabelledby"],state:"state",editable:[2,"editable","editable",we],optional:[2,"optional","optional",we],completed:[2,"completed","completed",we],hasError:[2,"hasError","hasError",we]},outputs:{interactedStream:"interacted"},exportAs:["cdkStep"],features:[Je],ngContentSelectors:t,decls:1,vars:0,template:function(o,a){o&1&&(Oe(),Hc(0,i,1,0,"ng-template"))},encapsulation:2})})()}return e})(),ta=(()=>{class e{_dir=u(Ts,{optional:!0});_changeDetectorRef=u($e);_elementRef=u(W);_destroyed=new k;_keyManager;_steps;steps=new Ot;_stepHeader;_sortedHeaders=new Ot;get linear(){return this._linear()}set linear(t){this._linear.set(t)}_linear=A(!1);get selectedIndex(){return this._selectedIndex()}set selectedIndex(t){this._steps?(this._isValidIndex(t),this.selectedIndex!==t&&(this.selected?._markAsInteracted(),!this._anyControlsInvalidOrPending(t)&&(t>=this.selectedIndex||this.steps.toArray()[t].editable)&&this._updateSelectedItemIndex(t))):this._selectedIndex.set(t)}_selectedIndex=A(0);get selected(){return this.steps?this.steps.toArray()[this.selectedIndex]:void 0}set selected(t){this.selectedIndex=t&&this.steps?this.steps.toArray().indexOf(t):-1}selectionChange=new te;selectedIndexChange=new te;_groupId=u(Nt).getId("cdk-stepper-");get orientation(){return this._orientation}set orientation(t){this._orientation=t,this._keyManager&&this._keyManager.withVerticalOrientation(t==="vertical")}_orientation="horizontal";ngAfterContentInit(){this._steps.changes.pipe(dt(this._steps),Qe(this._destroyed)).subscribe(t=>{this.steps.reset(t.filter(i=>i._stepper===this)),this.steps.forEach((i,r)=>i.index.set(r)),this.steps.notifyOnChanges()})}ngAfterViewInit(){if(this._stepHeader.changes.pipe(dt(this._stepHeader),Qe(this._destroyed)).subscribe(t=>{this._sortedHeaders.reset(t.toArray().sort((i,r)=>i._elementRef.nativeElement.compareDocumentPosition(r._elementRef.nativeElement)&Node.DOCUMENT_POSITION_FOLLOWING?-1:1)),this._sortedHeaders.notifyOnChanges()}),this._keyManager=new Pr(this._sortedHeaders).withWrap().withHomeAndEnd().withVerticalOrientation(this._orientation==="vertical"),this._keyManager.updateActiveItem(this.selectedIndex),(this._dir?this._dir.change:H()).pipe(dt(this._layoutDirection()),Qe(this._destroyed)).subscribe(t=>this._keyManager?.withHorizontalOrientation(t)),this._keyManager.updateActiveItem(this.selectedIndex),this.steps.changes.subscribe(()=>{this.selected||this._selectedIndex.set(Math.max(this.selectedIndex-1,0))}),this._isValidIndex(this.selectedIndex)||this._selectedIndex.set(0),this.linear&&this.selectedIndex>0){let t=this.steps.toArray().slice(0,this._selectedIndex());for(let i of t)i._markAsInteracted()}}ngOnDestroy(){this._keyManager?.destroy(),this.steps.destroy(),this._sortedHeaders.destroy(),this._destroyed.next(),this._destroyed.complete()}next(){this.selectedIndex=Math.min(this._selectedIndex()+1,this.steps.length-1)}previous(){this.selectedIndex=Math.max(this._selectedIndex()-1,0)}reset(){this._updateSelectedItemIndex(0),this.steps.forEach(t=>t.reset()),this._stateChanged()}_getStepLabelId(t){return`${this._groupId}-label-${t}`}_getStepContentId(t){return`${this._groupId}-content-${t}`}_stateChanged(){this._changeDetectorRef.markForCheck()}_getAnimationDirection(t){let i=t-this._selectedIndex();return i<0?this._layoutDirection()==="rtl"?"next":"previous":i>0?this._layoutDirection()==="rtl"?"previous":"next":"current"}_getFocusIndex(){return this._keyManager?this._keyManager.activeItemIndex:this._selectedIndex()}_updateSelectedItemIndex(t){let i=this.steps.toArray(),r=this._selectedIndex();this.selectionChange.emit({selectedIndex:t,previouslySelectedIndex:r,selectedStep:i[t],previouslySelectedStep:i[r]}),this._keyManager&&(this._containsFocus()?this._keyManager.setActiveItem(t):this._keyManager.updateActiveItem(t)),this._selectedIndex.set(t),this.selectedIndexChange.emit(t),this._stateChanged()}_onKeydown(t){let i=$o(t),r=t.keyCode,o=this._keyManager;o?.activeItemIndex!=null&&!i&&(r===32||r===13)?(this.selectedIndex=o.activeItemIndex,t.preventDefault()):o?.setFocusOrigin("keyboard").onKeydown(t)}_anyControlsInvalidOrPending(t){return this.linear&&t>=0?this.steps.toArray().slice(0,t).some(i=>{let r=i.stepControl;return(r?VS(r)||zO(r)||!i.interacted:!i.completed)&&!i.optional&&!i._completedOverride()}):!1}_layoutDirection(){return this._dir&&this._dir.value==="rtl"?"rtl":"ltr"}_containsFocus(){let t=this._elementRef.nativeElement,i=Ld();return t===i||t.contains(i)}_isValidIndex(t){return t>-1&&(!this.steps||t<this.steps.length)}static \u0275fac=function(i){return new(i||e)};static \u0275dir=M({type:e,selectors:[["","cdkStepper",""]],contentQueries:function(i,r,o){if(i&1&&rt(o,Mu,5)(o,Ng,5),i&2){let a;Q(a=X())&&(r._steps=a),Q(a=X())&&(r._stepHeader=a)}},inputs:{linear:[2,"linear","linear",we],selectedIndex:[2,"selectedIndex","selectedIndex",Eo],selected:"selected",orientation:"orientation"},outputs:{selectionChange:"selectionChange",selectedIndexChange:"selectedIndexChange"},exportAs:["cdkStepper"]})}return e})();function Nu(e){return typeof e=="function"}function BO(e){return Nu(e)?e().valid():e.valid}function VS(e){return Nu(e)?e().invalid():e.invalid}function zO(e){return Nu(e)?e().pending():e.pending}function UO(e){Nu(e)?e().reset():e.reset()}var BS=(()=>{class e{_stepper=u(ta);type="submit";static \u0275fac=function(i){return new(i||e)};static \u0275dir=M({type:e,selectors:[["button","cdkStepperNext",""]],hostVars:1,hostBindings:function(i,r){i&1&&be("click",function(){return r._stepper.next()}),i&2&&ln("type",r.type)},inputs:{type:"type"}})}return e})(),zS=(()=>{class e{_stepper=u(ta);type="button";static \u0275fac=function(i){return new(i||e)};static \u0275dir=M({type:e,selectors:[["button","cdkStepperPrevious",""]],hostVars:1,hostBindings:function(i,r){i&1&&be("click",function(){return r._stepper.previous()}),i&2&&ln("type",r.type)},inputs:{type:"type"}})}return e})();function US(e){return Error(`Unable to find icon with the name "${e}"`)}function HO(){return Error("Could not find HttpClient for use with Angular Material icons. Please add provideHttpClient() to your providers.")}function HS(e){return Error(`The URL provided to MatIconRegistry was not trusted as a resource URL via Angular's DomSanitizer. Attempted URL was "${e}".`)}function $S(e){return Error(`The literal provided to MatIconRegistry was not trusted as safe HTML by Angular's DomSanitizer. Attempted literal was "${e}".`)}var mi=class{url;svgText;options;svgElement=null;constructor(n,t,i){this.url=n,this.svgText=t,this.options=i}},qS=(()=>{class e{_httpClient;_sanitizer;_errorHandler;_document;_svgIconConfigs=new Map;_iconSetConfigs=new Map;_cachedIconsByUrl=new Map;_inProgressUrlFetches=new Map;_fontCssClassesByAlias=new Map;_resolvers=[];_defaultFontSetClass;constructor(t,i,r,o){this._httpClient=t,this._sanitizer=i,this._errorHandler=o,this._document=r}addSvgIcon(t,i,r){return this.addSvgIconInNamespace("",t,i,r)}addSvgIconLiteral(t,i,r){return this.addSvgIconLiteralInNamespace("",t,i,r)}addSvgIconInNamespace(t,i,r,o){return this._addSvgIconConfig(t,i,new mi(r,null,o))}addSvgIconResolver(t){return this._resolvers.push(t),this}addSvgIconLiteralInNamespace(t,i,r,o){let a=this._sanitizer.sanitize(Me.HTML,r);if(!a)throw $S(r);let s=Ho(a);return this._addSvgIconConfig(t,i,new mi("",s,o))}addSvgIconSet(t,i){return this.addSvgIconSetInNamespace("",t,i)}addSvgIconSetLiteral(t,i){return this.addSvgIconSetLiteralInNamespace("",t,i)}addSvgIconSetInNamespace(t,i,r){return this._addSvgIconSetConfig(t,new mi(i,null,r))}addSvgIconSetLiteralInNamespace(t,i,r){let o=this._sanitizer.sanitize(Me.HTML,i);if(!o)throw $S(i);let a=Ho(o);return this._addSvgIconSetConfig(t,new mi("",a,r))}registerFontClassAlias(t,i=t){return this._fontCssClassesByAlias.set(t,i),this}classNameForFontAlias(t){return this._fontCssClassesByAlias.get(t)||t}setDefaultFontSetClass(...t){return this._defaultFontSetClass=t,this}getDefaultFontSetClass(){return this._defaultFontSetClass??=GO(this._document),this._defaultFontSetClass}getSvgIconFromUrl(t){let i=this._sanitizer.sanitize(Me.RESOURCE_URL,t);if(!i)throw HS(t);let r=this._cachedIconsByUrl.get(i);return r?H(Tu(r)):this._loadSvgIconFromConfig(new mi(t,null)).pipe(ot(o=>this._cachedIconsByUrl.set(i,o)),z(o=>Tu(o)))}getNamedSvgIcon(t,i=""){let r=GS(i,t),o=this._svgIconConfigs.get(r);if(o)return this._getSvgFromConfig(o);if(o=this._getIconConfigFromResolvers(i,t),o)return this._svgIconConfigs.set(r,o),this._getSvgFromConfig(o);let a=this._iconSetConfigs.get(i);return a?this._getSvgFromIconSetConfigs(t,a):ca(US(r))}ngOnDestroy(){this._resolvers=[],this._svgIconConfigs.clear(),this._iconSetConfigs.clear(),this._cachedIconsByUrl.clear()}_getSvgFromConfig(t){return t.svgText?H(Tu(this._svgElementFromConfig(t))):this._loadSvgIconFromConfig(t).pipe(z(i=>Tu(i)))}_getSvgFromIconSetConfigs(t,i){let r=this._extractIconWithNameFromAnySet(t,i);if(r)return H(r);let o=i.filter(a=>!a.svgText).map(a=>this._loadSvgIconSetFromConfig(a).pipe(yi(s=>{let c=`Loading icon set URL: ${this._sanitizer.sanitize(Me.RESOURCE_URL,a.url)} failed: ${s.message}`;return this._errorHandler.handleError(new Error(c)),H(null)})));return ua(o).pipe(z(()=>{let a=this._extractIconWithNameFromAnySet(t,i);if(!a)throw US(t);return a}))}_extractIconWithNameFromAnySet(t,i){for(let r=i.length-1;r>=0;r--){let o=i[r];if(o.svgText&&o.svgText.toString().indexOf(t)>-1){let a=this._svgElementFromConfig(o),s=this._extractSvgIconFromSet(a,t,o.options);if(s)return s}}return null}_loadSvgIconFromConfig(t){return this._fetchIcon(t).pipe(ot(i=>t.svgText=i),z(()=>this._svgElementFromConfig(t)))}_loadSvgIconSetFromConfig(t){return t.svgText?H(null):this._fetchIcon(t).pipe(ot(i=>t.svgText=i))}_extractSvgIconFromSet(t,i,r){let o=t.querySelector(`[id="${i}"]`);if(!o)return null;let a=o.cloneNode(!0);if(a.removeAttribute("id"),a.nodeName.toLowerCase()==="svg")return this._setSvgAttributes(a,r);if(a.nodeName.toLowerCase()==="symbol")return this._setSvgAttributes(this._toSvgElement(a),r);let s=this._svgElementFromString(Ho("<svg></svg>"));return s.appendChild(a),this._setSvgAttributes(s,r)}_svgElementFromString(t){let i=this._document.createElement("DIV");i.innerHTML=t;let r=i.querySelector("svg");if(!r)throw Error("<svg> tag not found");return r}_toSvgElement(t){let i=this._svgElementFromString(Ho("<svg></svg>")),r=t.attributes;for(let o=0;o<r.length;o++){let{name:a,value:s}=r[o],l=a.toLowerCase();l!=="id"&&!l.startsWith("on")&&i.setAttribute(a,s)}for(let o=0;o<t.childNodes.length;o++)t.childNodes[o].nodeType===this._document.ELEMENT_NODE&&i.appendChild(t.childNodes[o].cloneNode(!0));return i}_setSvgAttributes(t,i){return t.setAttribute("fit",""),t.setAttribute("height","100%"),t.setAttribute("width","100%"),t.setAttribute("preserveAspectRatio","xMidYMid meet"),t.setAttribute("focusable","false"),i&&i.viewBox&&t.setAttribute("viewBox",i.viewBox),t}_fetchIcon(t){let{url:i,options:r}=t,o=r?.withCredentials??!1;if(!this._httpClient)throw HO();if(i==null)throw Error(`Cannot fetch icon from URL "${i}".`);let a=this._sanitizer.sanitize(Me.RESOURCE_URL,i);if(!a)throw HS(i);let s=this._inProgressUrlFetches.get(a);if(s)return s;let l=this._httpClient.get(a,{responseType:"text",withCredentials:o}).pipe(z(c=>Ho(c)),or(()=>this._inProgressUrlFetches.delete(a)),ma());return this._inProgressUrlFetches.set(a,l),l}_addSvgIconConfig(t,i,r){return this._svgIconConfigs.set(GS(t,i),r),this}_addSvgIconSetConfig(t,i){let r=this._iconSetConfigs.get(t);return r?r.push(i):this._iconSetConfigs.set(t,[i]),this}_svgElementFromConfig(t){if(!t.svgElement){let i=this._svgElementFromString(t.svgText);this._setSvgAttributes(i,t.options),t.svgElement=i}return t.svgElement}_getIconConfigFromResolvers(t,i){for(let r=0;r<this._resolvers.length;r++){let o=this._resolvers[r](i,t);if(o)return $O(o)?new mi(o.url,null,o.options):new mi(o,null)}}static \u0275fac=function(i){return new(i||e)(F(vh,8),F(yh),F(se,8),F(bt))};static \u0275prov=oe({token:e,factory:e.\u0275fac,providedIn:"root"})}return e})();function Tu(e){return e.cloneNode(!0)}function GS(e,n){return e+":"+n}function $O(e){return!!(e.url&&e.options)}function GO(e){let n=null,t=!1;return e.fonts&&typeof e.fonts.forEach=="function"&&e.fonts.forEach(i=>{let r=i.family.replace(/['"]/g,"").trim().toLowerCase();(r==="material icons"||r.startsWith("material icons "))&&(t=!0),r.startsWith("material symbols rounded")?n="rounded":r.startsWith("material symbols sharp")?n="sharp":r.startsWith("material symbols")&&(n="outlined")}),[n&&!t?`material-symbols-${n}`:"material-icons","mat-ligature-font"]}var qO=new _("MAT_ICON_DEFAULT_OPTIONS"),WO=new _("mat-icon-location",{providedIn:"root",factory:()=>{let e=u(se),n=e?e.location:null;return{getPathname:()=>n?n.pathname+n.search:""}}}),KS=["clip-path","color-profile","src","cursor","fill","filter","marker","marker-start","marker-mid","marker-end","mask","stroke"],KO=KS.map(e=>`[${e}]`).join(", "),YO=/^url\(['"]?#(.*?)['"]?\)$/;function WS(e){return e.replace(/[\\']/g,"\\$&")}var Ys=(()=>{class e{_elementRef=u(W);_iconRegistry=u(qS);_location=u(WO);_errorHandler=u(bt);_defaultColor;get color(){return this._color||this._defaultColor}set color(t){this._color=t}_color;inline=!1;get svgIcon(){return this._svgIcon}set svgIcon(t){t!==this._svgIcon&&(t?this._updateSvgIcon(t):this._svgIcon&&this._clearSvgElement(),this._svgIcon=t)}_svgIcon;get fontSet(){return this._fontSet}set fontSet(t){let i=this._cleanupFontValue(t);i!==this._fontSet&&(this._fontSet=i,this._updateFontIconClasses())}_fontSet;get fontIcon(){return this._fontIcon}set fontIcon(t){let i=this._cleanupFontValue(t);i!==this._fontIcon&&(this._fontIcon=i,this._updateFontIconClasses())}_fontIcon;_previousFontSetClass=[];_previousFontIconClass;_svgName=null;_svgNamespace=null;_previousPath;_elementsWithExternalReferences;_currentIconFetch=pe.EMPTY;constructor(){let t=u(new Li("aria-hidden"),{optional:!0}),i=u(qO,{optional:!0});i&&(i.color&&(this.color=this._defaultColor=i.color),i.fontSet&&(this.fontSet=i.fontSet)),t||this._elementRef.nativeElement.setAttribute("aria-hidden","true")}_splitIconName(t){if(!t)return["",""];let i=t.split(":");switch(i.length){case 1:return["",i[0]];case 2:return i;default:throw Error(`Invalid icon name: "${t}"`)}}ngOnInit(){this._updateFontIconClasses()}ngAfterViewChecked(){let t=this._elementsWithExternalReferences;if(t&&t.size){let i=this._location.getPathname();i!==this._previousPath&&(this._previousPath=i,this._prependPathToReferences(i))}}ngOnDestroy(){this._currentIconFetch.unsubscribe(),this._elementsWithExternalReferences&&this._elementsWithExternalReferences.clear()}_usingFontIcon(){return!this.svgIcon}_setSvgElement(t){this._clearSvgElement();let i=this._location.getPathname();this._previousPath=i,this._cacheChildrenWithExternalReferences(t),this._prependPathToReferences(i),this._elementRef.nativeElement.appendChild(t)}_clearSvgElement(){let t=this._elementRef.nativeElement,i=t.childNodes.length;for(this._elementsWithExternalReferences&&this._elementsWithExternalReferences.clear();i--;){let r=t.childNodes[i];(r.nodeType!==1||r.nodeName.toLowerCase()==="svg")&&r.remove()}}_updateFontIconClasses(){if(!this._usingFontIcon())return;let t=this._elementRef.nativeElement,i=(this.fontSet?this._iconRegistry.classNameForFontAlias(this.fontSet).split(/ +/):this._iconRegistry.getDefaultFontSetClass()).filter(r=>r.length>0);this._previousFontSetClass.forEach(r=>t.classList.remove(r)),i.forEach(r=>t.classList.add(r)),this._previousFontSetClass=i,this.fontIcon!==this._previousFontIconClass&&!i.includes("mat-ligature-font")&&(this._previousFontIconClass&&t.classList.remove(this._previousFontIconClass),this.fontIcon&&t.classList.add(this.fontIcon),this._previousFontIconClass=this.fontIcon)}_cleanupFontValue(t){return typeof t=="string"?t.trim().split(" ")[0]:t}_prependPathToReferences(t){let i=this._elementsWithExternalReferences,r=t.startsWith("//")?`/.${t}`:t,o=WS(r);i&&i.forEach((a,s)=>{a.forEach(l=>{let c=WS(l.value);s.setAttribute(l.name,`url('${o}#${c}')`)})})}_cacheChildrenWithExternalReferences(t){let i=t.querySelectorAll(KO),r=this._elementsWithExternalReferences=this._elementsWithExternalReferences||new Map;for(let o=0;o<i.length;o++)KS.forEach(a=>{let s=i[o],l=s.getAttribute(a),c=l?l.match(YO):null;if(c){let d=r.get(s);d||(d=[],r.set(s,d)),d.push({name:a,value:c[1]})}})}_updateSvgIcon(t){if(this._svgNamespace=null,this._svgName=null,this._currentIconFetch.unsubscribe(),t){let[i,r]=this._splitIconName(t);i&&(this._svgNamespace=i),r&&(this._svgName=r),this._currentIconFetch=this._iconRegistry.getNamedSvgIcon(r,i).pipe(At(1)).subscribe(o=>this._setSvgElement(o),o=>{let a=`Error retrieving icon ${i}:${r}! ${o.message}`;this._errorHandler.handleError(new Error(a))})}}static \u0275fac=function(i){return new(i||e)};static \u0275cmp=(function(){return j({type:e,selectors:[["mat-icon"]],hostAttrs:["role","img",1,"mat-icon","notranslate"],hostVars:10,hostBindings:function(r,o){r&2&&(Ee("data-mat-icon-type",o._usingFontIcon()?"font":"svg")("data-mat-icon-name",o._svgName||o.fontIcon)("data-mat-icon-namespace",o._svgNamespace||o.fontSet)("fontIcon",o._usingFontIcon()?o.fontIcon:null),wn(o.color?"mat-"+o.color:""),Z("mat-icon-inline",o.inline)("mat-icon-no-color",o.color!=="primary"&&o.color!=="accent"&&o.color!=="warn"))},inputs:{color:"color",inline:[2,"inline","inline",we],svgIcon:"svgIcon",fontSet:"fontSet",fontIcon:"fontIcon"},exportAs:["matIcon"],ngContentSelectors:["*"],decls:1,vars:0,template:function(r,o){r&1&&(Oe(),U(0))},styles:[`mat-icon, mat-icon.mat-primary, mat-icon.mat-accent, mat-icon.mat-warn {
  color: var(--%NS%mat-icon-color, inherit);
}

.mat-icon {
  -webkit-user-select: none;
  user-select: none;
  background-repeat: no-repeat;
  display: inline-block;
  fill: currentColor;
  height: 24px;
  width: 24px;
  overflow: hidden;
}
.mat-icon.mat-icon-inline {
  font-size: inherit;
  height: inherit;
  line-height: inherit;
  width: inherit;
}
.mat-icon.mat-ligature-font[fontIcon]::before {
  content: attr(fontIcon);
}

[dir=rtl] .mat-icon-rtl-mirror {
  transform: scale(-1, 1);
}

.mat-form-field:not(.mat-form-field-appearance-legacy) .mat-form-field-prefix .mat-icon,
.mat-form-field:not(.mat-form-field-appearance-legacy) .mat-form-field-suffix .mat-icon {
  display: block;
}
.mat-form-field:not(.mat-form-field-appearance-legacy) .mat-form-field-prefix .mat-icon-button .mat-icon,
.mat-form-field:not(.mat-form-field-appearance-legacy) .mat-form-field-suffix .mat-icon-button .mat-icon {
  margin: auto;
}
`],encapsulation:2})})()}return e})();var Zs=(()=>{class e extends Tg{static \u0275fac=(()=>{let t;return function(r){return(t||(t=et(e)))(r||e)}})();static \u0275dir=M({type:e,selectors:[["","matStepLabel",""]],features:[_e]})}return e})(),ZO=(()=>{class e{changes=new k;optionalLabel="Optional";completedLabel="Completed";editableLabel="Editable";static \u0275fac=function(i){return new(i||e)};static \u0275prov=T({token:e,factory:e.\u0275fac})}return e})(),kg=(()=>{class e extends Ng{_intl=u(ZO);_focusMonitor=u(Or);_intlSubscription;state;label;errorMessage;iconOverrides;index;selected=!1;active=!1;optional=!1;disableRipple=!1;color;constructor(){super();let t=u(Xt);t.load(Hi),t.load(Xh);let i=u($e);this._intlSubscription=this._intl.changes.subscribe(()=>i.markForCheck())}ngAfterViewInit(){this._focusMonitor.monitor(this._elementRef,!0)}ngOnDestroy(){this._intlSubscription.unsubscribe(),this._focusMonitor.stopMonitoring(this._elementRef)}focus(t,i){t?this._focusMonitor.focusVia(this._elementRef,t,i):this._elementRef.nativeElement.focus(i)}_stringLabel(){return this.label instanceof Zs?null:this.label}_templateLabel(){return this.label instanceof Zs?this.label:null}_getHostElement(){return this._elementRef.nativeElement}_getDefaultTextForState(t){return t=="number"?`${this.index+1}`:t=="edit"?"create":t=="error"?"warning":t}_hasEmptyLabel(){return!this._stringLabel()&&!this._templateLabel()&&!this._hasOptionalLabel()&&!this._hasErrorLabel()}_hasOptionalLabel(){return this.optional&&this.state!=="error"}_hasErrorLabel(){return this.state==="error"}static \u0275fac=function(i){return new(i||e)};static \u0275cmp=(function(){let t=(f,h,g)=>({index:f,active:h,optional:g});function i(f,h){if(f&1&&sn(0,2),f&2){let g=le();K("ngTemplateOutlet",g.iconOverrides[g.state])("ngTemplateOutletContext",$p(2,t,g.index,g.active,g.optional))}}function r(f,h){if(f&1&&(b(0,"span",7),x(1),y()),f&2){let g=le(2);C(),cn(g._getDefaultTextForState(g.state))}}function o(f,h){if(f&1&&(b(0,"span",8),x(1),y()),f&2){let g=le(3);C(),cn(g._intl.completedLabel)}}function a(f,h){if(f&1&&(b(0,"span",8),x(1),y()),f&2){let g=le(3);C(),cn(g._intl.editableLabel)}}function s(f,h){if(f&1&&(de(0,o,2,1,"span",8)(1,a,2,1,"span",8),b(2,"mat-icon",7),x(3),y()),f&2){let g=le(2);ue(g.state==="done"?0:g.state==="edit"?1:-1),C(3),cn(g._getDefaultTextForState(g.state))}}function l(f,h){if(f&1&&de(0,r,2,1,"span",7)(1,s,4,2),f&2){let g,D=le();ue((g=D.state)==="number"?0:1)}}function c(f,h){f&1&&(b(0,"div",4),sn(1,9),y()),f&2&&(C(),K("ngTemplateOutlet",h.template))}function d(f,h){if(f&1&&(b(0,"div",4),x(1),y()),f&2){let g=le();C(),cn(g.label)}}function m(f,h){if(f&1&&(b(0,"div",5),x(1),y()),f&2){let g=le();C(),cn(g._intl.optionalLabel)}}function p(f,h){if(f&1&&(b(0,"div",6),x(1),y()),f&2){let g=le();C(),cn(g.errorMessage)}}return j({type:e,selectors:[["mat-step-header"]],hostAttrs:["role","",1,"mat-step-header"],hostVars:4,hostBindings:function(h,g){h&2&&(wn("mat-"+(g.color||"primary")),Z("mat-step-header-empty-label",g._hasEmptyLabel()))},inputs:{state:"state",label:"label",errorMessage:"errorMessage",iconOverrides:"iconOverrides",index:"index",selected:"selected",active:"active",optional:"optional",disableRipple:"disableRipple",color:"color"},features:[_e],decls:10,vars:17,consts:[["matRipple","",1,"mat-step-header-ripple","mat-focus-indicator",3,"matRippleTrigger","matRippleDisabled"],[1,"mat-step-icon-content"],[3,"ngTemplateOutlet","ngTemplateOutletContext"],[1,"mat-step-label"],[1,"mat-step-text-label"],[1,"mat-step-optional"],[1,"mat-step-sub-label-error"],["aria-hidden","true"],[1,"cdk-visually-hidden"],[3,"ngTemplateOutlet"]],template:function(h,g){if(h&1&&(He(0,"div",0),b(1,"div")(2,"div",1),de(3,i,1,6,"ng-container",2)(4,l,2,1),y()(),b(5,"div",3),de(6,c,2,1,"div",4)(7,d,2,1,"div",4),de(8,m,2,1,"div",5),de(9,p,2,1,"div",6),y()),h&2){let D;K("matRippleTrigger",g._getHostElement())("matRippleDisabled",g.disableRipple),C(),wn(Hp("mat-step-icon-state-",g.state," mat-step-icon")),Z("mat-step-icon-selected",g.selected),C(2),ue(g.iconOverrides&&g.iconOverrides[g.state]?3:4),C(2),Z("mat-step-label-active",g.active)("mat-step-label-selected",g.selected)("mat-step-label-error",g.state=="error"),C(),ue((D=g._templateLabel())?6:g._stringLabel()?7:-1,D),C(2),ue(g._hasOptionalLabel()?8:-1),C(),ue(g._hasErrorLabel()?9:-1)}},dependencies:[y0,Io,Ys],styles:[`.mat-step-header {
  overflow: hidden;
  outline: none;
  cursor: pointer;
  position: relative;
  box-sizing: content-box;
  -webkit-tap-highlight-color: transparent;
}
.mat-step-header:focus-visible .mat-focus-indicator::before {
  content: "";
}
.mat-step-header:hover[aria-disabled=true] {
  cursor: default;
}
.mat-step-header:hover:not([aria-disabled]), .mat-step-header:hover[aria-disabled=false] {
  background-color: var(--%NS%mat-stepper-header-hover-state-layer-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) calc(var(--%NS%mat-sys-hover-state-layer-opacity) * 100%), transparent));
  border-radius: var(--%NS%mat-stepper-header-hover-state-layer-shape, var(--%NS%mat-sys-corner-medium));
}
.mat-step-header:hover:not([aria-disabled]) .mat-step-header-ripple::before, .mat-step-header:hover[aria-disabled=false] .mat-step-header-ripple::before {
  border-radius: var(--%NS%mat-stepper-header-hover-state-layer-shape, var(--%NS%mat-sys-corner-medium));
}
.mat-step-header.cdk-keyboard-focused, .mat-step-header.cdk-program-focused {
  background-color: var(--%NS%mat-stepper-header-focus-state-layer-color, color-mix(in srgb, var(--%NS%mat-sys-on-surface) calc(var(--%NS%mat-sys-focus-state-layer-opacity) * 100%), transparent));
  border-radius: var(--%NS%mat-stepper-header-focus-state-layer-shape, var(--%NS%mat-sys-corner-medium));
}
.mat-step-header.cdk-keyboard-focused .mat-step-header-ripple::before, .mat-step-header.cdk-program-focused .mat-step-header-ripple::before {
  border-radius: var(--%NS%mat-stepper-header-focus-state-layer-shape, var(--%NS%mat-sys-corner-medium));
}
@media (hover: none) {
  .mat-step-header:hover {
    background: none;
  }
}
@media (forced-colors: active) {
  .mat-step-header {
    outline: solid 1px;
  }
  .mat-step-header[aria-selected=true] .mat-step-label {
    text-decoration: underline;
  }
  .mat-step-header[aria-disabled=true] {
    outline-color: GrayText;
  }
  .mat-step-header[aria-disabled=true] .mat-step-label,
  .mat-step-header[aria-disabled=true] .mat-step-icon,
  .mat-step-header[aria-disabled=true] .mat-step-optional {
    color: GrayText;
  }
}

.mat-step-optional {
  font-size: 12px;
  color: var(--%NS%mat-stepper-header-optional-label-text-color, var(--%NS%mat-sys-on-surface-variant));
}

.mat-step-sub-label-error {
  font-size: 12px;
  font-weight: normal;
}

.mat-step-icon {
  border-radius: var(--%NS%mat-stepper-header-icon-shape, var(--%NS%mat-sys-corner-full));
  height: 24px;
  width: 24px;
  flex-shrink: 0;
  position: relative;
  color: var(--%NS%mat-stepper-header-icon-foreground-color, var(--%NS%mat-sys-surface));
  background-color: var(--%NS%mat-stepper-header-icon-background-color, var(--%NS%mat-sys-on-surface-variant));
}

.mat-step-icon-content {
  position: absolute;
  top: 50%;
  left: 50%;
  transform: translate(-50%, -50%);
  display: flex;
}

.mat-step-icon .mat-icon {
  font-size: 16px;
  height: 16px;
  width: 16px;
}

.mat-step-icon-state-error {
  background-color: var(--%NS%mat-stepper-header-error-state-icon-background-color, transparent);
  color: var(--%NS%mat-stepper-header-error-state-icon-foreground-color, var(--%NS%mat-sys-error));
}
.mat-step-icon-state-error .mat-icon {
  font-size: 24px;
  height: 24px;
  width: 24px;
}

.mat-step-label {
  display: inline-block;
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
  min-width: 50px;
  vertical-align: middle;
  font-family: var(--%NS%mat-stepper-header-label-text-font, var(--%NS%mat-sys-title-small-font));
  font-size: var(--%NS%mat-stepper-header-label-text-size, var(--%NS%mat-sys-title-small-size));
  font-weight: var(--%NS%mat-stepper-header-label-text-weight, var(--%NS%mat-sys-title-small-weight));
  color: var(--%NS%mat-stepper-header-label-text-color, var(--%NS%mat-sys-on-surface-variant));
}
.mat-step-label.mat-step-label-active {
  color: var(--%NS%mat-stepper-header-selected-state-label-text-color, var(--%NS%mat-sys-on-surface-variant));
}
.mat-step-label.mat-step-label-error {
  color: var(--%NS%mat-stepper-header-error-state-label-text-color, var(--%NS%mat-sys-error));
  font-size: var(--%NS%mat-stepper-header-error-state-label-text-size, var(--%NS%mat-sys-title-small-size));
}
.mat-step-label.mat-step-label-selected {
  font-size: var(--%NS%mat-stepper-header-selected-state-label-text-size, var(--%NS%mat-sys-title-small-size));
  font-weight: var(--%NS%mat-stepper-header-selected-state-label-text-weight, var(--%NS%mat-sys-title-small-weight));
}
.mat-step-header-empty-label .mat-step-label {
  min-width: 0;
}

.mat-step-text-label {
  text-overflow: ellipsis;
  overflow: hidden;
}

.mat-step-header .mat-step-header-ripple {
  top: 0;
  left: 0;
  right: 0;
  bottom: 0;
  position: absolute;
  pointer-events: none;
}

.mat-step-icon-selected {
  background-color: var(--%NS%mat-stepper-header-selected-state-icon-background-color, var(--%NS%mat-sys-primary));
  color: var(--%NS%mat-stepper-header-selected-state-icon-foreground-color, var(--%NS%mat-sys-on-primary));
}

.mat-step-icon-state-done {
  background-color: var(--%NS%mat-stepper-header-done-state-icon-background-color, var(--%NS%mat-sys-primary));
  color: var(--%NS%mat-stepper-header-done-state-icon-foreground-color, var(--%NS%mat-sys-on-primary));
}

.mat-step-icon-state-edit {
  background-color: var(--%NS%mat-stepper-header-edit-state-icon-background-color, var(--%NS%mat-sys-primary));
  color: var(--%NS%mat-stepper-header-edit-state-icon-foreground-color, var(--%NS%mat-sys-on-primary));
}
`],encapsulation:2})})()}return e})(),QO=(()=>{class e{templateRef=u(Et);name;static \u0275fac=function(i){return new(i||e)};static \u0275dir=M({type:e,selectors:[["ng-template","matStepperIcon",""]],inputs:{name:[0,"matStepperIcon","name"]}})}return e})(),XO=(()=>{class e{_template=u(Et);static \u0275fac=function(i){return new(i||e)};static \u0275dir=M({type:e,selectors:[["ng-template","matStepContent",""]]})}return e})(),Ag=(()=>{class e extends Mu{_errorStateMatcher=u(Qo,{skipSelf:!0});_viewContainerRef=u(Ft);_isSelected=pe.EMPTY;stepLabel=void 0;color;_lazyContent;_portal;ngAfterContentInit(){this._isSelected=this._stepper.steps.changes.pipe(ut(()=>this._stepper.selectionChange.pipe(z(t=>t.selectedStep===this),dt(this._stepper.selected===this)))).subscribe(t=>{t&&this._lazyContent&&!this._portal&&(this._portal=new Ki(this._lazyContent._template,this._viewContainerRef))})}ngOnDestroy(){this._isSelected.unsubscribe()}isErrorState(t,i){let r=this._errorStateMatcher.isErrorState(t,i),o=!!(t&&t.invalid&&this.interacted);return r||o}isSignalErrorState(t){let i=this._errorStateMatcher.isSignalErrorState?.(t)??!1,r=!!(t&&t().invalid()&&this.interacted);return i||r}static \u0275fac=(()=>{let t;return function(r){return(t||(t=et(e)))(r||e)}})();static \u0275cmp=(function(){let t=["*"];function i(o,a){}function r(o,a){if(o&1&&(U(0),It(1,i,0,0,"ng-template",0)),o&2){let s=le();C(),K("cdkPortalOutlet",s._portal)}}return j({type:e,selectors:[["mat-step"]],contentQueries:function(a,s,l){if(a&1&&rt(l,Zs,5)(l,XO,5),a&2){let c;Q(c=X())&&(s.stepLabel=c.first),Q(c=X())&&(s._lazyContent=c.first)}},hostAttrs:["hidden",""],inputs:{color:"color"},exportAs:["matStep"],features:[je([{provide:Qo,useExisting:e},{provide:Mu,useExisting:e}]),_e],ngContentSelectors:t,decls:1,vars:0,consts:[[3,"cdkPortalOutlet"]],template:function(a,s){a&1&&(Oe(),It(0,r,2,1,"ng-template"))},dependencies:[Eu],encapsulation:2})})()}return e})(),Rg=(()=>{class e extends ta{_ngZone=u(q);_renderer=u(Ue);_animationsDisabled=Lt();_cleanupTransition;_isAnimating=A(!1);_stepHeader=void 0;_animatedContainers;_steps=void 0;steps=new Ot;_icons;animationDone=new te;disableRipple=!1;color;labelPosition="end";headerPosition="top";ariaLabel=null;headerPrefix=Kt(null);_iconOverrides={};get animationDuration(){return this._animationDuration}set animationDuration(t){/^[0-9]+(?:\.[0-9]+)?$/.test(t)?this._animationDuration=t+"ms":/^[0-9]+(?:\.[0-9]+)?(?:ms|s)$/.test(t)?this._animationDuration=t:this._animationDuration=""}_animationDuration="";_isServer=!u(Ye).isBrowser;constructor(){super();let i=u(W).nativeElement.nodeName.toLowerCase();this.orientation=i==="mat-vertical-stepper"?"vertical":"horizontal"}ngAfterContentInit(){super.ngAfterContentInit(),this._icons.forEach(({name:t,templateRef:i})=>this._iconOverrides[t]=i),this.steps.changes.pipe(Qe(this._destroyed)).subscribe(()=>this._stateChanged()),this.selectedIndexChange.pipe(Qe(this._destroyed)).subscribe(()=>{let t=this._getAnimationDuration();t==="0ms"||t==="0s"?this._onAnimationDone():this._isAnimating.set(!0)}),this._ngZone.runOutsideAngular(()=>{this._animationsDisabled||setTimeout(()=>{this._elementRef.nativeElement.classList.add("mat-stepper-animations-enabled"),this._cleanupTransition=this._renderer.listen(this._elementRef.nativeElement,"transitionend",this._handleTransitionend)},200)})}ngAfterViewInit(){if(super.ngAfterViewInit(),typeof queueMicrotask=="function"){let t=!1;this._animatedContainers.changes.pipe(dt(null),Qe(this._destroyed)).subscribe(()=>queueMicrotask(()=>{t||(t=!0,this.animationDone.emit()),this._stateChanged()}))}}ngOnDestroy(){super.ngOnDestroy(),this._cleanupTransition?.()}_getAnimationDuration(){return this._animationsDisabled?"0ms":this.animationDuration?this.animationDuration:this.orientation==="horizontal"?"500ms":"225ms"}_handleTransitionend=t=>{let i=t.target;if(!i)return;let r=this.orientation==="horizontal"&&t.propertyName==="transform"&&i.classList.contains("mat-horizontal-stepper-content-current"),o=this.orientation==="vertical"&&t.propertyName==="grid-template-rows"&&i.classList.contains("mat-vertical-content-container-active");(r||o)&&this._animatedContainers.find(s=>s.nativeElement===i)&&this._onAnimationDone()};_onAnimationDone(){this._isAnimating.set(!1),this.animationDone.emit()}static \u0275fac=function(i){return new(i||e)};static \u0275cmp=(function(){let t=["animatedContainer"],i=["*"],r=w=>({steps:w}),o=w=>({step:w});function a(w,R){w&1&&U(0)}function s(w,R){if(w&1&&(b(0,"div",5),sn(1,9)(2,6),y()),w&2){let I=le(2),O=yt(6);C(),K("ngTemplateOutlet",I.headerPrefix()),C(),K("ngTemplateOutlet",O)("ngTemplateOutletContext",Pi(3,r,I.steps))}}function l(w,R){if(w&1&&sn(0,6),w&2){let I=le(2),O=yt(6);K("ngTemplateOutlet",O)("ngTemplateOutletContext",Pi(2,r,I.steps))}}function c(w,R){if(w&1&&(b(0,"div",10,2),sn(2,9),y()),w&2){let I=R.$implicit,O=R.$index,Fe=le(2);wn("mat-horizontal-stepper-content-"+Fe._getAnimationDirection(O)),K("id",Fe._getStepContentId(O)),Ee("aria-labelledby",Fe._getStepLabelId(O))("inert",Fe.selectedIndex===O?null:""),C(2),K("ngTemplateOutlet",I.content)}}function d(w,R){if(w&1&&(b(0,"div",3),de(1,s,3,5,"div",5)(2,l,1,4,"ng-container",6),b(3,"div",7),Oi(4,c,3,6,"div",8,es),y()()),w&2){let I=le();C(),ue(I.headerPrefix()?1:2),C(3),Fi(I.steps)}}function m(w,R){if(w&1&&sn(0,9),w&2){let I=le(2);K("ngTemplateOutlet",I.headerPrefix())}}function p(w,R){if(w&1&&(b(0,"div",11),sn(1,6),b(2,"div",12,2)(4,"div",13)(5,"div",14),sn(6,9),y()()()()),w&2){let I=R.$implicit,O=R.$index,Fe=R.$index,jt=R.$count,Tt=le(2),Vt=yt(4);C(),K("ngTemplateOutlet",Vt)("ngTemplateOutletContext",Pi(11,o,I)),C(),Z("mat-stepper-vertical-line",Fe!==jt-1)("mat-vertical-content-container-active",Tt.selectedIndex===O),Ee("inert",Tt.selectedIndex===O?null:"")("aria-label",Tt.ariaLabel),C(2),K("id",Tt._getStepContentId(O)),Ee("aria-labelledby",Tt._getStepLabelId(O)),C(2),K("ngTemplateOutlet",I.content)}}function f(w,R){if(w&1&&(b(0,"div",4),de(1,m,1,1,"ng-container",9),Oi(2,p,7,13,"div",11,es),y()),w&2){let I=le();C(),ue(I.headerPrefix()?1:-1),C(),Fi(I.steps)}}function h(w,R){if(w&1){let I=Pn();b(0,"mat-step-header",15),be("click",function(){let Fe=St(I).step;return Ct(Fe.select())})("keydown",function(Fe){St(I);let jt=le();return Ct(jt._onKeydown(Fe))}),y()}if(w&2){let I=R.step,O=le();Z("mat-horizontal-stepper-header",O.orientation==="horizontal")("mat-vertical-stepper-header",O.orientation==="vertical"),K("tabIndex",O._getFocusIndex()===I.index()?0:-1)("id",O._getStepLabelId(I.index()))("index",I.index())("state",I.indicatorType())("label",I.stepLabel||I.label)("selected",I.isSelected())("active",I.isNavigable())("optional",I.optional)("errorMessage",I.errorMessage)("iconOverrides",O._iconOverrides)("disableRipple",O.disableRipple||!I.isNavigable())("color",I.color||O.color),Ee("role",O.orientation==="horizontal"?"tab":"button")("aria-posinset",O.orientation==="horizontal"?I.index()+1:null)("aria-setsize",O.orientation==="horizontal"?O.steps.length:null)("aria-selected",O.orientation==="horizontal"?I.isSelected():null)("aria-current",O.orientation==="vertical"&&I.isSelected()?"step":null)("aria-expanded",O.orientation==="vertical"?I.isSelected():null)("aria-controls",O._getStepContentId(I.index()))("aria-label",I.ariaLabel||null)("aria-labelledby",!I.ariaLabel&&I.ariaLabelledby?I.ariaLabelledby:null)("aria-disabled",I.isNavigable()?null:!0)}}function g(w,R){w&1&&He(0,"div",17)}function D(w,R){if(w&1&&(sn(0,6),de(1,g,1,0,"div",17)),w&2){let I=R.$implicit,O=R.$index,Fe=R.$count;le(2);let jt=yt(4);K("ngTemplateOutlet",jt)("ngTemplateOutletContext",Pi(3,o,I)),C(),ue(O!==Fe-1?1:-1)}}function P(w,R){if(w&1&&(b(0,"div",16),Oi(1,D,2,5,null,null,es),y()),w&2){let I=R.steps,O=le();Ee("aria-label",O.ariaLabel),C(),Fi(I)}}return j({type:e,selectors:[["mat-stepper"],["mat-vertical-stepper"],["mat-horizontal-stepper"],["","matStepper",""]],contentQueries:function(R,I,O){if(R&1&&rt(O,Ag,5)(O,QO,5),R&2){let Fe;Q(Fe=X())&&(I._steps=Fe),Q(Fe=X())&&(I._icons=Fe)}},viewQuery:function(R,I){if(R&1&&Wt(kg,5)(t,5),R&2){let O;Q(O=X())&&(I._stepHeader=O),Q(O=X())&&(I._animatedContainers=O)}},hostVars:14,hostBindings:function(R,I){R&2&&(Co("--%NS%mat-stepper-animation-duration",I._getAnimationDuration()),Z("mat-stepper-horizontal",I.orientation==="horizontal")("mat-stepper-vertical",I.orientation==="vertical")("mat-stepper-label-position-end",I.orientation==="horizontal"&&I.labelPosition=="end")("mat-stepper-label-position-bottom",I.orientation==="horizontal"&&I.labelPosition=="bottom")("mat-stepper-header-position-bottom",I.headerPosition==="bottom")("mat-stepper-animating",I._isAnimating()))},inputs:{disableRipple:"disableRipple",color:"color",labelPosition:"labelPosition",headerPosition:"headerPosition",ariaLabel:[0,"aria-label","ariaLabel"],headerPrefix:[1,"headerPrefix"],animationDuration:"animationDuration"},outputs:{animationDone:"animationDone"},exportAs:["matStepper","matVerticalStepper","matHorizontalStepper"],features:[je([{provide:ta,useExisting:e}]),_e],ngContentSelectors:i,decls:7,vars:2,consts:[["stepTemplate",""],["horizontalStepsTemplate",""],["animatedContainer",""],[1,"mat-horizontal-stepper-wrapper"],[1,"mat-vertical-stepper-wrapper"],[1,"mat-horizontal-stepper-header-wrapper"],[3,"ngTemplateOutlet","ngTemplateOutletContext"],[1,"mat-horizontal-content-container"],["role","tabpanel",1,"mat-horizontal-stepper-content",3,"id","class"],[3,"ngTemplateOutlet"],["role","tabpanel",1,"mat-horizontal-stepper-content",3,"id"],[1,"mat-step"],[1,"mat-vertical-content-container"],["role","region",1,"mat-vertical-stepper-content",3,"id"],[1,"mat-vertical-content"],[3,"click","keydown","tabIndex","id","index","state","label","selected","active","optional","errorMessage","iconOverrides","disableRipple","color"],["aria-orientation","horizontal","role","tablist",1,"mat-horizontal-stepper-header-container"],[1,"mat-stepper-horizontal-line"]],template:function(R,I){if(R&1&&(Oe(),de(0,a,1,0),de(1,d,6,1,"div",3)(2,f,4,1,"div",4),It(3,h,1,26,"ng-template",null,0,Cr)(5,P,3,1,"ng-template",null,1,Cr)),R&2){let O;ue(I._isServer?0:-1),C(),ue((O=I.orientation)==="horizontal"?1:O==="vertical"?2:-1)}},dependencies:[Io,kg],styles:[`.mat-stepper-vertical,
.mat-stepper-horizontal {
  display: block;
  font-family: var(--%NS%mat-stepper-container-text-font, var(--%NS%mat-sys-body-medium-font));
  background: var(--%NS%mat-stepper-container-color, var(--%NS%mat-sys-surface));
}

.mat-horizontal-stepper-header-wrapper {
  align-items: center;
  display: flex;
}

.mat-horizontal-stepper-header-container {
  white-space: nowrap;
  display: flex;
  align-items: center;
  flex-grow: 1;
}
.mat-stepper-label-position-bottom .mat-horizontal-stepper-header-container {
  align-items: flex-start;
}
.mat-stepper-header-position-bottom .mat-horizontal-stepper-header-container {
  order: 1;
}

.mat-stepper-horizontal-line {
  border-top-width: 1px;
  border-top-style: solid;
  flex: auto;
  height: 0;
  margin: 0 -16px;
  min-width: 32px;
  border-top-color: var(--%NS%mat-stepper-line-color, var(--%NS%mat-sys-outline));
}
.mat-stepper-label-position-bottom .mat-stepper-horizontal-line {
  margin: 0;
  min-width: 0;
  position: relative;
  top: calc(calc((var(--%NS%mat-stepper-header-height, 72px) - 24px) / 2) + 12px);
}

.mat-stepper-label-position-bottom .mat-horizontal-stepper-header:not(:first-child)::before, [dir=rtl] .mat-stepper-label-position-bottom .mat-horizontal-stepper-header:not(:last-child)::before, .mat-stepper-label-position-bottom .mat-horizontal-stepper-header:not(:last-child)::after, [dir=rtl] .mat-stepper-label-position-bottom .mat-horizontal-stepper-header:not(:first-child)::after {
  border-top-width: 1px;
  border-top-style: solid;
  content: "";
  display: inline-block;
  height: 0;
  position: absolute;
  width: calc(50% - 20px);
}

.mat-horizontal-stepper-header {
  display: flex;
  overflow: hidden;
  align-items: center;
  padding: 0 24px;
  height: var(--%NS%mat-stepper-header-height, 72px);
}
.mat-horizontal-stepper-header .mat-step-icon {
  margin-right: 8px;
  flex: none;
}
[dir=rtl] .mat-horizontal-stepper-header .mat-step-icon {
  margin-right: 0;
  margin-left: 8px;
}
.mat-horizontal-stepper-header.mat-step-header-empty-label .mat-step-icon {
  margin: 0;
}
.mat-horizontal-stepper-header::before, .mat-horizontal-stepper-header::after {
  border-top-color: var(--%NS%mat-stepper-line-color, var(--%NS%mat-sys-outline));
}
.mat-stepper-label-position-bottom .mat-horizontal-stepper-header {
  padding: calc((var(--%NS%mat-stepper-header-height, 72px) - 24px) / 2) 24px;
}
.mat-stepper-label-position-bottom .mat-horizontal-stepper-header::before, .mat-stepper-label-position-bottom .mat-horizontal-stepper-header::after {
  top: calc(calc((var(--%NS%mat-stepper-header-height, 72px) - 24px) / 2) + 12px);
}
.mat-stepper-label-position-bottom .mat-horizontal-stepper-header {
  box-sizing: border-box;
  flex-direction: column;
  height: auto;
}
.mat-stepper-label-position-bottom .mat-horizontal-stepper-header:not(:last-child)::after, [dir=rtl] .mat-stepper-label-position-bottom .mat-horizontal-stepper-header:not(:first-child)::after {
  right: 0;
}
.mat-stepper-label-position-bottom .mat-horizontal-stepper-header:not(:first-child)::before, [dir=rtl] .mat-stepper-label-position-bottom .mat-horizontal-stepper-header:not(:last-child)::before {
  left: 0;
}
[dir=rtl] .mat-stepper-label-position-bottom .mat-horizontal-stepper-header:last-child::before, [dir=rtl] .mat-stepper-label-position-bottom .mat-horizontal-stepper-header:first-child::after {
  display: none;
}
.mat-stepper-label-position-bottom .mat-horizontal-stepper-header .mat-step-icon {
  margin-right: 0;
  margin-left: 0;
}
.mat-stepper-label-position-bottom .mat-horizontal-stepper-header .mat-step-label {
  padding: 16px 0 0 0;
  text-align: center;
  width: 100%;
}

.mat-vertical-stepper-header {
  display: flex;
  align-items: center;
  height: 24px;
  padding: calc((var(--%NS%mat-stepper-header-height, 72px) - 24px) / 2) 24px;
}
.mat-vertical-stepper-header .mat-step-icon {
  margin-right: 12px;
}
[dir=rtl] .mat-vertical-stepper-header .mat-step-icon {
  margin-right: 0;
  margin-left: 12px;
}

.mat-horizontal-stepper-wrapper {
  display: flex;
  flex-direction: column;
}

.mat-horizontal-stepper-content {
  visibility: hidden;
  overflow: hidden;
  outline: 0;
  height: 0;
}
.mat-stepper-animations-enabled .mat-horizontal-stepper-content {
  transition: transform var(--%NS%mat-stepper-animation-duration, 0) cubic-bezier(0.35, 0, 0.25, 1);
}
.mat-horizontal-stepper-content.mat-horizontal-stepper-content-previous {
  transform: translate3d(-100%, 0, 0);
}
.mat-horizontal-stepper-content.mat-horizontal-stepper-content-next {
  transform: translate3d(100%, 0, 0);
}
.mat-horizontal-stepper-content.mat-horizontal-stepper-content-current {
  visibility: visible;
  transform: none;
  height: auto;
}
.mat-stepper-horizontal:not(.mat-stepper-animating) .mat-horizontal-stepper-content.mat-horizontal-stepper-content-current {
  overflow: visible;
}

.mat-horizontal-content-container {
  overflow: hidden;
  padding: 0 24px 24px 24px;
}
@media (forced-colors: active) {
  .mat-horizontal-content-container {
    outline: solid 1px;
  }
}
.mat-stepper-header-position-bottom .mat-horizontal-content-container {
  padding: 24px 24px 0 24px;
}

.mat-vertical-content-container {
  display: grid;
  grid-template-rows: 0fr;
  grid-template-columns: 100%;
  margin-left: 36px;
  border: 0;
  position: relative;
}
.mat-stepper-animations-enabled .mat-vertical-content-container {
  transition: grid-template-rows var(--%NS%mat-stepper-animation-duration, 0) cubic-bezier(0.4, 0, 0.2, 1);
}
.mat-vertical-content-container.mat-vertical-content-container-active {
  grid-template-rows: 1fr;
}
.mat-step:last-child .mat-vertical-content-container {
  border: none;
}
@media (forced-colors: active) {
  .mat-vertical-content-container {
    outline: solid 1px;
  }
}
[dir=rtl] .mat-vertical-content-container {
  margin-left: 0;
  margin-right: 36px;
}
@supports not (grid-template-rows: 0fr) {
  .mat-vertical-content-container {
    height: 0;
  }
  .mat-vertical-content-container.mat-vertical-content-container-active {
    height: auto;
  }
}

.mat-stepper-vertical-line::before {
  content: "";
  position: absolute;
  left: 0;
  border-left-width: 1px;
  border-left-style: solid;
  border-left-color: var(--%NS%mat-stepper-line-color, var(--%NS%mat-sys-outline));
  top: calc(8px - calc((var(--%NS%mat-stepper-header-height, 72px) - 24px) / 2));
  bottom: calc(8px - calc((var(--%NS%mat-stepper-header-height, 72px) - 24px) / 2));
}
[dir=rtl] .mat-stepper-vertical-line::before {
  left: auto;
  right: 0;
}

.mat-vertical-stepper-content {
  overflow: hidden;
  outline: 0;
  visibility: hidden;
}
.mat-stepper-animations-enabled .mat-vertical-stepper-content {
  transition: visibility var(--%NS%mat-stepper-animation-duration, 0) linear;
}
.mat-vertical-content-container-active > .mat-vertical-stepper-content {
  visibility: visible;
}

.mat-vertical-content {
  padding: 0 24px 24px 24px;
}
`],encapsulation:2})})()}return e})(),YS=(()=>{class e extends BS{static \u0275fac=(()=>{let t;return function(r){return(t||(t=et(e)))(r||e)}})();static \u0275dir=M({type:e,selectors:[["button","matStepperNext",""]],hostAttrs:[1,"mat-stepper-next"],hostVars:1,hostBindings:function(i,r){i&2&&ln("type",r.type)},features:[_e]})}return e})(),ZS=(()=>{class e extends zS{static \u0275fac=(()=>{let t;return function(r){return(t||(t=et(e)))(r||e)}})();static \u0275dir=M({type:e,selectors:[["button","matStepperPrevious",""]],hostAttrs:[1,"mat-stepper-previous"],hostVars:1,hostBindings:function(i,r){i&2&&ln("type",r.type)},features:[_e]})}return e})(),QS=(()=>{class e{static \u0275fac=function(i){return new(i||e)};static \u0275mod=ge({type:e});static \u0275inj=fe({providers:[Qo],imports:[Rg,kg,ct]})}return e})();function e1(e,n){e&1&&(b(0,"div")(1,"button",13),x(2,"Next"),y()())}function t1(e,n){e&1&&(b(0,"div")(1,"button",13),x(2,"Skip"),y()())}function n1(e,n){e&1&&x(0,"Done")}var ku=class e{route=u(Sn);allocatingService=u(ea);changeDetectorRef=u($e);allocationParsingService=u(Xo);allocationId;allocation;stepperOrientation;filename="";data=[""];_formBuilder=u(iS);manualFormGroup=this._formBuilder.group({emailCtrl:""});manualForm=new Wi({emails:new Wo("")});constructor(){let n=u(eg);this.stepperOrientation=n.observe("(min-width: 800px)").pipe(z(({matches:t})=>t?"horizontal":"vertical")),this.allocationId=parseInt(this.route.snapshot.params.id),this.allocatingService.getAllocationById(this.allocationId).then(t=>{this.allocation=new Jo(t),this.changeDetectorRef.markForCheck()})}submitManualAddresses(){this.allocatingService.submitEmailAddresses(this.manualForm.value.emails??"")}onFileSelected(n){let t=n.target.files[0];this.filename=t.name;let i=new FileReader;i.readAsText(t,"UTF-8"),i.onload=()=>{this.data=i.result.trim().split(",")},i.onerror=r=>{console.log(r)}}downloadAllocation(){let n=this.allocationParsingService.doAllocationParsing(this.data,this.allocation),t=new Blob([JSON.stringify(n)],{type:"application/json"});this.allocationParsingService.saveAs(t,`allocation${this.allocationId}.txt`)}static \u0275fac=function(t){return new(t||e)};static \u0275cmp=j({type:e,selectors:[["app-parse"]],decls:46,vars:9,consts:[["test",""],["fileUpload",""],[1,"parse-text"],["aria-label","Email addresses stepper",1,"parse-stepper",3,"orientation"],["label","Upload email addresses",3,"optional"],["type","file",1,"file-input",3,"change"],[1,"file-upload"],["mat-mini-fab","",1,"upload-btn",3,"click"],["label","Manual email entry",3,"stepControl"],[1,"email-form",3,"formGroup"],[1,"email-form-width"],["matInput","","formControlName","emailCtrl","rows","5","placeholder","example1@org.com, example2@org.com, ..."],["matButton","","matStepperPrevious",""],["matButton","","matStepperNext",""],["matStepLabel",""],["matButton","filled",3,"click"]],template:function(t,i){if(t&1){let r=Pn();b(0,"div",2)(1,"h2"),x(2),y(),b(3,"p"),x(4,"This allocation schedule can be re-created using student email addresses rather than numbers. You can specify the email addresses either by uploading a file or by entering them manually."),y(),b(5,"mat-stepper",3,0),ts(7,"async"),b(8,"mat-step",4)(9,"p"),x(10,"The uploaded file should comprise a single line of text, with email addresses separated by a comma."),y(),b(11,"p"),x(12,"There must be exactly the same number of email addresses as your class size."),y(),b(13,"input",5,1),be("change",function(a){return i.onFileSelected(a)}),y(),b(15,"div",6)(16,"button",7),be("click",function(){St(r);let a=yt(14);return Ct(a.click())}),b(17,"mat-icon"),x(18,"attach_file"),y()(),x(19),y(),de(20,e1,3,0,"div")(21,t1,3,0,"div"),y(),b(22,"mat-step",8)(23,"p"),x(24,"Type in an email address for each participant as a comma-separated list."),y(),b(25,"p"),x(26,"There must be exactly the same number of email addresses as your class size."),y(),b(27,"form",9)(28,"mat-form-field",10)(29,"mat-label"),x(30,"Email addresses"),y(),b(31,"textarea",11),Mp(),y()(),b(32,"div")(33,"button",12),x(34,"Back"),y(),b(35,"button",13),x(36,"Next"),y()()()(),b(37,"mat-step"),It(38,n1,1,0,"ng-template",14),b(39,"p"),x(40,"You are now done! Allocation file should be downloaded shortly. Press the button below if download does not start within five seconds."),y(),b(41,"button",15),be("click",function(){return i.downloadAllocation()}),x(42,"Download"),y(),b(43,"div")(44,"button",12),x(45,"Back"),y()()()()()}t&2&&(C(2),Ln("You have selected: ",i.allocation?.display),C(3),K("orientation",ns(7,7,i.stepperOrientation)),C(3),K("optional",!0),C(11),Ln(" ",i.filename||"No file uploaded yet."," "),C(),ue(i.filename?20:21),C(2),K("stepControl",i.manualFormGroup),C(5),K("formGroup",i.manualFormGroup),C(4),Np())},dependencies:[Vr,Zo,jr,$i,En,C0,vu,bu,oS,pu,su,eS,fu,$s,bg,Ys,QS,Ag,Zs,Rg,YS,ZS,nh],styles:[".parse-text[_ngcontent-%COMP%]{font-size:16px;line-height:28px}h1[_ngcontent-%COMP%], h2[_ngcontent-%COMP%]{margin:16px 0;font-weight:400}.mat-stepper-horizontal[_ngcontent-%COMP%]{margin-top:8px}.mat-mdc-form-field[_ngcontent-%COMP%]{margin-top:16px}.email-form[_ngcontent-%COMP%]{min-width:150px;max-width:600px;width:100%}.email-form-width[_ngcontent-%COMP%]{width:100%}.file-input[_ngcontent-%COMP%]{display:none}.file-upload[_ngcontent-%COMP%]{margin:16px 0 10px}.upload-btn[_ngcontent-%COMP%]{margin-right:10px}"]})};var i1=()=>["/search"],Au=class e{static \u0275fac=function(t){return new(t||e)};static \u0275cmp=j({type:e,selectors:[["app-info-box"]],decls:53,vars:2,consts:[[1,"info-text"],["href","#allocation-description","target","_self"],["href","https://www.mdpi.com/2073-8994/13/1/13"],["href","https://doi.org/10.3390/sym18020269"],["id","allocation-description"],[1,"get-started"],["matButton","filled",3,"routerLink"]],template:function(t,i){t&1&&(b(0,"div",0)(1,"h1"),x(2,"BoRAT - Breakout Room Allocation schedule Tool"),y(),b(3,"p"),x(4,"Scheduling a tennis tournament? Looking to divide the students you teach into groups?"),y(),b(5,"p"),x(6,"You can use BoRAT to generate allocation schedules, so that no two participants are paired with each other more than once."),y(),b(7,"h2"),x(8,"Getting started"),y(),b(9,"p"),x(10,"To generate an allocation schedule, simply specify:"),y(),b(11,"ul")(12,"li"),x(13,"the number of students in your class"),y(),b(14,"li"),x(15,"the desired number of rounds (optional)"),y()(),b(16,"p"),x(17,"Note that you do not specify the size of the groups: the system will automatically generate "),b(18,"a",1),x(19,"good balanced allocation schedules"),y(),x(20,". More than one allocation schedule may be available for your combination of class size and number of rounds."),y(),b(21,"p"),x(22,"Once an allocation schedule has been generated, if you wish, you will be able to associate the schedule with a list of student email addresses."),y(),b(23,"h2"),x(24,"We'd love to hear how you use our allocations!"),y(),b(25,"p"),x(26,"Please email us at alice.miller AT glasgow.ac.uk and let us know!"),y(),b(27,"p"),x(28,'This tool is based on "Breakout Group Allocation Schedules and the Social Golfer Problem with Adjacent Group Sizes", by Alice Miller, Matthew Barr, William Kavanagh, Ivaylo Valkov and Helen C. Purchase. Published in the '),b(29,"a",2),x(30,"Symmetry Journal"),y(),x(31,", December 2020. Please cite us if you use this tool. The constructions used in this paper are also the subject of the following paper: \u201CCombinatorial solutions to the Social Golfer Problem and Social Golfer Problem with Adjacent Group Sizes\u201D, by Alice Miller, Ivaylo Valkov and R. Julian R. Abel. Published in the "),b(32,"a",3),x(33,"Symmetry Journal"),y(),x(34,", January 2026."),y(),b(35,"h2",4),x(36,"What exactly is an allocation schedule?"),y(),b(37,"p"),x(38,"For a set of v participants, a good balanced allocation schedule is a balanced allocation schedule for which:"),y(),b(39,"ol")(40,"li"),x(41,"There are at most 2 group sizes,"),y(),b(42,"li"),x(43,"Group sizes differ by at most 1,"),y(),b(44,"li"),x(45,"Every round has the same distribution of group sizes,"),y(),b(46,"li"),x(47,"If v \u2265 12 all groups have size at least 3,"),y(),b(48,"li"),x(49,"If v \u2265 20 and there are two group sizes then all groups have size between 4 and 6."),y()()(),b(50,"div",5)(51,"a",6),x(52,"Get Started"),y()()),t&2&&(C(51),K("routerLink",jn(1,i1)))},dependencies:[Hn,En],styles:[".info-text[_ngcontent-%COMP%]{font-size:16px;line-height:28px}h1[_ngcontent-%COMP%], h2[_ngcontent-%COMP%]{margin:32px 0 16px;font-weight:400}.get-started[_ngcontent-%COMP%]{display:flex;justify-content:center}"]})};var Ru=class e{static \u0275fac=function(t){return new(t||e)};static \u0275cmp=j({type:e,selectors:[["app-about"]],decls:36,vars:0,consts:[["src","borat-logo.png",1,"borat-logo"],["href","https://www.mdpi.com/2073-8994/13/1/13"],["href","https://doi.org/10.3390/sym18020269"]],template:function(t,i){t&1&&(xe(0,"h3"),x(1,"BoRAT - Breakout Room Allocation schedule Tool "),vt(2,"img",0),Ce(),xe(3,"p"),x(4,"We'd love to hear how you use our allocations. Please email us at alice.miller AT glasgow.ac.uk and let us know!"),Ce(),xe(5,"p"),x(6,'This tool is based on "Breakout Group Allocation Schedules and the Social Golfer Problem with Adjacent Group Sizes", by Alice Miller, Matthew Barr, William Kavanagh, Ivaylo Valkov and Helen C. Purchase. Published in the '),xe(7,"a",1),x(8,"Symmetry Journal"),Ce(),x(9,", December 2020. Please cite us if you use this tool."),Ce(),xe(10,"p"),x(11,"The constructions used in this paper are also the subject of the following paper:"),vt(12,"br"),x(13," \u201CCombinatorial solutions to the Social Golfer Problem and Social Golfer Problem with Adjacent Group Sizes\u201D, by Alice Miller, Ivaylo Valkov and R. Julian R. Abel. Published in the "),xe(14,"a",2),x(15,"Symmetry Journal"),Ce(),x(16,", January 2026."),Ce(),xe(17,"p"),x(18,"This page will produce an allocation schedule that will allow you to specify group membership for students when creating Zoom breakout rooms."),Ce(),xe(19,"p"),x(20,"Each generated allocation schedule comprises a set of 'rounds', where each round is a set of student groups. The primary constraint for an allocation schedule is that no two students will be paired with each other more than once."),Ce(),xe(21,"p"),x(22,"To generate an allocation schedule, you need to specify:"),Ce(),xe(23,"ol")(24,"li"),x(25,"the number of students in your class, a number between 6 and 150 (and some instances for up to 204)"),Ce(),xe(26,"li"),x(27,"the number of rounds required"),Ce()(),xe(28,"p"),x(29,"The range of this second number will vary depending on class size (for example, ten rounds for a class of fifteen is impossible), and it should be a number between 3 and 40. You will be able to see all allocation schedules with at least this number of rounds. If no such allocations exist try reducing the number of rounds."),Ce(),xe(30,"p"),x(31,"Note that you do not specify the size of the groups: the system will automatically generate good balanced allocation schedules. More than one allocation schedule may be available for your combination of class size and number of rounds."),Ce(),xe(32,"p"),x(33,"If your class size is larger than 100, we suggest that you split it into subsets containing fewer than 100 students, and generate a separate allocation schedule for each subset."),Ce(),xe(34,"p"),x(35,"Once an allocation schedule has been generated, if you wish, you will be able to associate the schedule with a list of student email addresses."),Ce())},styles:["h3[_ngcontent-%COMP%]{font-weight:500}.borat-logo[_ngcontent-%COMP%]{height:64px}"]})};var r1=[{path:"",component:Au,title:"Welcome to Borat"},{path:"search",component:Iu,title:"Search allocations"},{path:"parse/:id",component:ku,title:"Parse allocation"},{path:"about",component:Ru,title:"About"}],XS=r1;uh(Qd,{providers:[qh(XS)]}).catch(e=>console.error(e));
