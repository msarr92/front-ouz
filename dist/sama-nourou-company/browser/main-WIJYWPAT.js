var lw=Object.defineProperty,uw=Object.defineProperties;var dw=Object.getOwnPropertyDescriptors;var qy=Object.getOwnPropertySymbols;var fw=Object.prototype.hasOwnProperty,hw=Object.prototype.propertyIsEnumerable;var Xy=(n,e,t)=>e in n?lw(n,e,{enumerable:!0,configurable:!0,writable:!0,value:t}):n[e]=t,le=(n,e)=>{for(var t in e||={})fw.call(e,t)&&Xy(n,t,e[t]);if(qy)for(var t of qy(e))hw.call(e,t)&&Xy(n,t,e[t]);return n},tt=(n,e)=>uw(n,dw(e));var qs=(n,e,t)=>new Promise((i,r)=>{var s=c=>{try{a(t.next(c))}catch(l){r(l)}},o=c=>{try{a(t.throw(c))}catch(l){r(l)}},a=c=>c.done?i(c.value):Promise.resolve(c.value).then(s,o);a((t=t.apply(n,e)).next())});function Uh(n,e){return Object.is(n,e)}var Qt=null,ml=!1,Bh=1,Jn=Symbol("SIGNAL");function st(n){let e=Qt;return Qt=n,e}function Vh(){return Qt}var wa={version:0,lastCleanEpoch:0,dirty:!1,producerNode:void 0,producerLastReadVersion:void 0,producerIndexOfThis:void 0,nextProducerIndex:0,liveConsumerNode:void 0,liveConsumerIndexOfThis:void 0,consumerAllowSignalWrites:!1,consumerIsAlwaysLive:!1,kind:"unknown",producerMustRecompute:()=>!1,producerRecomputeValue:()=>{},consumerMarkedDirty:()=>{},consumerOnSignalRead:()=>{}};function Ca(n){if(ml)throw new Error("");if(Qt===null)return;Qt.consumerOnSignalRead(n);let e=Qt.nextProducerIndex++;if(_l(Qt),e<Qt.producerNode.length&&Qt.producerNode[e]!==n&&Ea(Qt)){let t=Qt.producerNode[e];yl(t,Qt.producerIndexOfThis[e])}Qt.producerNode[e]!==n&&(Qt.producerNode[e]=n,Qt.producerIndexOfThis[e]=Ea(Qt)?Zy(n,Qt,e):0),Qt.producerLastReadVersion[e]=n.version}function Yy(){Bh++}function Hh(n){if(!(Ea(n)&&!n.dirty)&&!(!n.dirty&&n.lastCleanEpoch===Bh)){if(!n.producerMustRecompute(n)&&!Wh(n)){kh(n);return}n.producerRecomputeValue(n),kh(n)}}function zh(n){if(n.liveConsumerNode===void 0)return;let e=ml;ml=!0;try{for(let t of n.liveConsumerNode)t.dirty||pw(t)}finally{ml=e}}function Gh(){return Qt?.consumerAllowSignalWrites!==!1}function pw(n){n.dirty=!0,zh(n),n.consumerMarkedDirty?.(n)}function kh(n){n.dirty=!1,n.lastCleanEpoch=Bh}function vl(n){return n&&(n.nextProducerIndex=0),st(n)}function jh(n,e){if(st(e),!(!n||n.producerNode===void 0||n.producerIndexOfThis===void 0||n.producerLastReadVersion===void 0)){if(Ea(n))for(let t=n.nextProducerIndex;t<n.producerNode.length;t++)yl(n.producerNode[t],n.producerIndexOfThis[t]);for(;n.producerNode.length>n.nextProducerIndex;)n.producerNode.pop(),n.producerLastReadVersion.pop(),n.producerIndexOfThis.pop()}}function Wh(n){_l(n);for(let e=0;e<n.producerNode.length;e++){let t=n.producerNode[e],i=n.producerLastReadVersion[e];if(i!==t.version||(Hh(t),i!==t.version))return!0}return!1}function $h(n){if(_l(n),Ea(n))for(let e=0;e<n.producerNode.length;e++)yl(n.producerNode[e],n.producerIndexOfThis[e]);n.producerNode.length=n.producerLastReadVersion.length=n.producerIndexOfThis.length=0,n.liveConsumerNode&&(n.liveConsumerNode.length=n.liveConsumerIndexOfThis.length=0)}function Zy(n,e,t){if(Jy(n),n.liveConsumerNode.length===0&&Ky(n))for(let i=0;i<n.producerNode.length;i++)n.producerIndexOfThis[i]=Zy(n.producerNode[i],n,i);return n.liveConsumerIndexOfThis.push(t),n.liveConsumerNode.push(e)-1}function yl(n,e){if(Jy(n),n.liveConsumerNode.length===1&&Ky(n))for(let i=0;i<n.producerNode.length;i++)yl(n.producerNode[i],n.producerIndexOfThis[i]);let t=n.liveConsumerNode.length-1;if(n.liveConsumerNode[e]=n.liveConsumerNode[t],n.liveConsumerIndexOfThis[e]=n.liveConsumerIndexOfThis[t],n.liveConsumerNode.length--,n.liveConsumerIndexOfThis.length--,e<n.liveConsumerNode.length){let i=n.liveConsumerIndexOfThis[e],r=n.liveConsumerNode[e];_l(r),r.producerIndexOfThis[i]=e}}function Ea(n){return n.consumerIsAlwaysLive||(n?.liveConsumerNode?.length??0)>0}function _l(n){n.producerNode??=[],n.producerIndexOfThis??=[],n.producerLastReadVersion??=[]}function Jy(n){n.liveConsumerNode??=[],n.liveConsumerIndexOfThis??=[]}function Ky(n){return n.producerNode!==void 0}function qh(n,e){let t=Object.create(mw);t.computation=n,e!==void 0&&(t.equal=e);let i=()=>{if(Hh(t),Ca(t),t.value===gl)throw t.error;return t.value};return i[Jn]=t,i}var Fh=Symbol("UNSET"),Lh=Symbol("COMPUTING"),gl=Symbol("ERRORED"),mw=tt(le({},wa),{value:Fh,dirty:!0,error:null,equal:Uh,kind:"computed",producerMustRecompute(n){return n.value===Fh||n.value===Lh},producerRecomputeValue(n){if(n.value===Lh)throw new Error("Detected cycle in computations.");let e=n.value;n.value=Lh;let t=vl(n),i,r=!1;try{i=n.computation(),st(null),r=e!==Fh&&e!==gl&&i!==gl&&n.equal(e,i)}catch(s){i=gl,n.error=s}finally{jh(n,t)}if(r){n.value=e;return}n.value=i,n.version++}});function gw(){throw new Error}var Qy=gw;function e_(n){Qy(n)}function Xh(n){Qy=n}var vw=null;function Yh(n,e){let t=Object.create(xl);t.value=n,e!==void 0&&(t.equal=e);let i=()=>(Ca(t),t.value);return i[Jn]=t,i}function Ta(n,e){Gh()||e_(n),n.equal(n.value,e)||(n.value=e,yw(n))}function Zh(n,e){Gh()||e_(n),Ta(n,e(n.value))}var xl=tt(le({},wa),{equal:Uh,value:void 0,kind:"signal"});function yw(n){n.version++,Yy(),zh(n),vw?.()}function Jh(n){let e=st(null);try{return n()}finally{st(e)}}var Kh;function Da(){return Kh}function Yi(n){let e=Kh;return Kh=n,e}var Ml=Symbol("NotFound");function He(n){return typeof n=="function"}function Xs(n){let t=n(i=>{Error.call(i),i.stack=new Error().stack});return t.prototype=Object.create(Error.prototype),t.prototype.constructor=t,t}var bl=Xs(n=>function(t){n(this),this.message=t?`${t.length} errors occurred during unsubscription:
${t.map((i,r)=>`${r+1}) ${i.toString()}`).join(`
  `)}`:"",this.name="UnsubscriptionError",this.errors=t});function Aa(n,e){if(n){let t=n.indexOf(e);0<=t&&n.splice(t,1)}}var $t=class n{constructor(e){this.initialTeardown=e,this.closed=!1,this._parentage=null,this._finalizers=null}unsubscribe(){let e;if(!this.closed){this.closed=!0;let{_parentage:t}=this;if(t)if(this._parentage=null,Array.isArray(t))for(let s of t)s.remove(this);else t.remove(this);let{initialTeardown:i}=this;if(He(i))try{i()}catch(s){e=s instanceof bl?s.errors:[s]}let{_finalizers:r}=this;if(r){this._finalizers=null;for(let s of r)try{t_(s)}catch(o){e=e??[],o instanceof bl?e=[...e,...o.errors]:e.push(o)}}if(e)throw new bl(e)}}add(e){var t;if(e&&e!==this)if(this.closed)t_(e);else{if(e instanceof n){if(e.closed||e._hasParent(this))return;e._addParent(this)}(this._finalizers=(t=this._finalizers)!==null&&t!==void 0?t:[]).push(e)}}_hasParent(e){let{_parentage:t}=this;return t===e||Array.isArray(t)&&t.includes(e)}_addParent(e){let{_parentage:t}=this;this._parentage=Array.isArray(t)?(t.push(e),t):t?[t,e]:e}_removeParent(e){let{_parentage:t}=this;t===e?this._parentage=null:Array.isArray(t)&&Aa(t,e)}remove(e){let{_finalizers:t}=this;t&&Aa(t,e),e instanceof n&&e._removeParent(this)}};$t.EMPTY=(()=>{let n=new $t;return n.closed=!0,n})();var Qh=$t.EMPTY;function Sl(n){return n instanceof $t||n&&"closed"in n&&He(n.remove)&&He(n.add)&&He(n.unsubscribe)}function t_(n){He(n)?n():n.unsubscribe()}var oi={onUnhandledError:null,onStoppedNotification:null,Promise:void 0,useDeprecatedSynchronousErrorHandling:!1,useDeprecatedNextContext:!1};var Ys={setTimeout(n,e,...t){let{delegate:i}=Ys;return i?.setTimeout?i.setTimeout(n,e,...t):setTimeout(n,e,...t)},clearTimeout(n){let{delegate:e}=Ys;return(e?.clearTimeout||clearTimeout)(n)},delegate:void 0};function El(n){Ys.setTimeout(()=>{let{onUnhandledError:e}=oi;if(e)e(n);else throw n})}function Ia(){}var n_=ep("C",void 0,void 0);function i_(n){return ep("E",void 0,n)}function r_(n){return ep("N",n,void 0)}function ep(n,e,t){return{kind:n,value:e,error:t}}var cs=null;function Zs(n){if(oi.useDeprecatedSynchronousErrorHandling){let e=!cs;if(e&&(cs={errorThrown:!1,error:null}),n(),e){let{errorThrown:t,error:i}=cs;if(cs=null,t)throw i}}else n()}function s_(n){oi.useDeprecatedSynchronousErrorHandling&&cs&&(cs.errorThrown=!0,cs.error=n)}var ls=class extends $t{constructor(e){super(),this.isStopped=!1,e?(this.destination=e,Sl(e)&&e.add(this)):this.destination=Ew}static create(e,t,i){return new Js(e,t,i)}next(e){this.isStopped?np(r_(e),this):this._next(e)}error(e){this.isStopped?np(i_(e),this):(this.isStopped=!0,this._error(e))}complete(){this.isStopped?np(n_,this):(this.isStopped=!0,this._complete())}unsubscribe(){this.closed||(this.isStopped=!0,super.unsubscribe(),this.destination=null)}_next(e){this.destination.next(e)}_error(e){try{this.destination.error(e)}finally{this.unsubscribe()}}_complete(){try{this.destination.complete()}finally{this.unsubscribe()}}},bw=Function.prototype.bind;function tp(n,e){return bw.call(n,e)}var ip=class{constructor(e){this.partialObserver=e}next(e){let{partialObserver:t}=this;if(t.next)try{t.next(e)}catch(i){wl(i)}}error(e){let{partialObserver:t}=this;if(t.error)try{t.error(e)}catch(i){wl(i)}else wl(e)}complete(){let{partialObserver:e}=this;if(e.complete)try{e.complete()}catch(t){wl(t)}}},Js=class extends ls{constructor(e,t,i){super();let r;if(He(e)||!e)r={next:e??void 0,error:t??void 0,complete:i??void 0};else{let s;this&&oi.useDeprecatedNextContext?(s=Object.create(e),s.unsubscribe=()=>this.unsubscribe(),r={next:e.next&&tp(e.next,s),error:e.error&&tp(e.error,s),complete:e.complete&&tp(e.complete,s)}):r=e}this.destination=new ip(r)}};function wl(n){oi.useDeprecatedSynchronousErrorHandling?s_(n):El(n)}function Sw(n){throw n}function np(n,e){let{onStoppedNotification:t}=oi;t&&Ys.setTimeout(()=>t(n,e))}var Ew={closed:!0,next:Ia,error:Sw,complete:Ia};var Ks=typeof Symbol=="function"&&Symbol.observable||"@@observable";function Vn(n){return n}function rp(...n){return sp(n)}function sp(n){return n.length===0?Vn:n.length===1?n[0]:function(t){return n.reduce((i,r)=>r(i),t)}}var yt=(()=>{class n{constructor(t){t&&(this._subscribe=t)}lift(t){let i=new n;return i.source=this,i.operator=t,i}subscribe(t,i,r){let s=Cw(t)?t:new Js(t,i,r);return Zs(()=>{let{operator:o,source:a}=this;s.add(o?o.call(s,a):a?this._subscribe(s):this._trySubscribe(s))}),s}_trySubscribe(t){try{return this._subscribe(t)}catch(i){t.error(i)}}forEach(t,i){return i=o_(i),new i((r,s)=>{let o=new Js({next:a=>{try{t(a)}catch(c){s(c),o.unsubscribe()}},error:s,complete:r});this.subscribe(o)})}_subscribe(t){var i;return(i=this.source)===null||i===void 0?void 0:i.subscribe(t)}[Ks](){return this}pipe(...t){return sp(t)(this)}toPromise(t){return t=o_(t),new t((i,r)=>{let s;this.subscribe(o=>s=o,o=>r(o),()=>i(s))})}}return n.create=e=>new n(e),n})();function o_(n){var e;return(e=n??oi.Promise)!==null&&e!==void 0?e:Promise}function ww(n){return n&&He(n.next)&&He(n.error)&&He(n.complete)}function Cw(n){return n&&n instanceof ls||ww(n)&&Sl(n)}function op(n){return He(n?.lift)}function dt(n){return e=>{if(op(e))return e.lift(function(t){try{return n(t,this)}catch(i){this.error(i)}});throw new TypeError("Unable to lift unknown Observable type")}}function ot(n,e,t,i,r){return new ap(n,e,t,i,r)}var ap=class extends ls{constructor(e,t,i,r,s,o){super(e),this.onFinalize=s,this.shouldUnsubscribe=o,this._next=t?function(a){try{t(a)}catch(c){e.error(c)}}:super._next,this._error=r?function(a){try{r(a)}catch(c){e.error(c)}finally{this.unsubscribe()}}:super._error,this._complete=i?function(){try{i()}catch(a){e.error(a)}finally{this.unsubscribe()}}:super._complete}unsubscribe(){var e;if(!this.shouldUnsubscribe||this.shouldUnsubscribe()){let{closed:t}=this;super.unsubscribe(),!t&&((e=this.onFinalize)===null||e===void 0||e.call(this))}}};function Qs(){return dt((n,e)=>{let t=null;n._refCount++;let i=ot(e,void 0,void 0,void 0,()=>{if(!n||n._refCount<=0||0<--n._refCount){t=null;return}let r=n._connection,s=t;t=null,r&&(!s||r===s)&&r.unsubscribe(),e.unsubscribe()});n.subscribe(i),i.closed||(t=n.connect())})}var eo=class extends yt{constructor(e,t){super(),this.source=e,this.subjectFactory=t,this._subject=null,this._refCount=0,this._connection=null,op(e)&&(this.lift=e.lift)}_subscribe(e){return this.getSubject().subscribe(e)}getSubject(){let e=this._subject;return(!e||e.isStopped)&&(this._subject=this.subjectFactory()),this._subject}_teardown(){this._refCount=0;let{_connection:e}=this;this._subject=this._connection=null,e?.unsubscribe()}connect(){let e=this._connection;if(!e){e=this._connection=new $t;let t=this.getSubject();e.add(this.source.subscribe(ot(t,void 0,()=>{this._teardown(),t.complete()},i=>{this._teardown(),t.error(i)},()=>this._teardown()))),e.closed&&(this._connection=null,e=$t.EMPTY)}return e}refCount(){return Qs()(this)}};var a_=Xs(n=>function(){n(this),this.name="ObjectUnsubscribedError",this.message="object unsubscribed"});var qt=(()=>{class n extends yt{constructor(){super(),this.closed=!1,this.currentObservers=null,this.observers=[],this.isStopped=!1,this.hasError=!1,this.thrownError=null}lift(t){let i=new Cl(this,this);return i.operator=t,i}_throwIfClosed(){if(this.closed)throw new a_}next(t){Zs(()=>{if(this._throwIfClosed(),!this.isStopped){this.currentObservers||(this.currentObservers=Array.from(this.observers));for(let i of this.currentObservers)i.next(t)}})}error(t){Zs(()=>{if(this._throwIfClosed(),!this.isStopped){this.hasError=this.isStopped=!0,this.thrownError=t;let{observers:i}=this;for(;i.length;)i.shift().error(t)}})}complete(){Zs(()=>{if(this._throwIfClosed(),!this.isStopped){this.isStopped=!0;let{observers:t}=this;for(;t.length;)t.shift().complete()}})}unsubscribe(){this.isStopped=this.closed=!0,this.observers=this.currentObservers=null}get observed(){var t;return((t=this.observers)===null||t===void 0?void 0:t.length)>0}_trySubscribe(t){return this._throwIfClosed(),super._trySubscribe(t)}_subscribe(t){return this._throwIfClosed(),this._checkFinalizedStatuses(t),this._innerSubscribe(t)}_innerSubscribe(t){let{hasError:i,isStopped:r,observers:s}=this;return i||r?Qh:(this.currentObservers=null,s.push(t),new $t(()=>{this.currentObservers=null,Aa(s,t)}))}_checkFinalizedStatuses(t){let{hasError:i,thrownError:r,isStopped:s}=this;i?t.error(r):s&&t.complete()}asObservable(){let t=new yt;return t.source=this,t}}return n.create=(e,t)=>new Cl(e,t),n})(),Cl=class extends qt{constructor(e,t){super(),this.destination=e,this.source=t}next(e){var t,i;(i=(t=this.destination)===null||t===void 0?void 0:t.next)===null||i===void 0||i.call(t,e)}error(e){var t,i;(i=(t=this.destination)===null||t===void 0?void 0:t.error)===null||i===void 0||i.call(t,e)}complete(){var e,t;(t=(e=this.destination)===null||e===void 0?void 0:e.complete)===null||t===void 0||t.call(e)}_subscribe(e){var t,i;return(i=(t=this.source)===null||t===void 0?void 0:t.subscribe(e))!==null&&i!==void 0?i:Qh}};var un=class extends qt{constructor(e){super(),this._value=e}get value(){return this.getValue()}_subscribe(e){let t=super._subscribe(e);return!t.closed&&e.next(this._value),t}getValue(){let{hasError:e,thrownError:t,_value:i}=this;if(e)throw t;return this._throwIfClosed(),i}next(e){super.next(this._value=e)}};var In=new yt(n=>n.complete());function c_(n){return n&&He(n.schedule)}function l_(n){return n[n.length-1]}function Tl(n){return He(l_(n))?n.pop():void 0}function Dr(n){return c_(l_(n))?n.pop():void 0}function d_(n,e,t,i){function r(s){return s instanceof t?s:new t(function(o){o(s)})}return new(t||(t=Promise))(function(s,o){function a(u){try{l(i.next(u))}catch(f){o(f)}}function c(u){try{l(i.throw(u))}catch(f){o(f)}}function l(u){u.done?s(u.value):r(u.value).then(a,c)}l((i=i.apply(n,e||[])).next())})}function u_(n){var e=typeof Symbol=="function"&&Symbol.iterator,t=e&&n[e],i=0;if(t)return t.call(n);if(n&&typeof n.length=="number")return{next:function(){return n&&i>=n.length&&(n=void 0),{value:n&&n[i++],done:!n}}};throw new TypeError(e?"Object is not iterable.":"Symbol.iterator is not defined.")}function us(n){return this instanceof us?(this.v=n,this):new us(n)}function f_(n,e,t){if(!Symbol.asyncIterator)throw new TypeError("Symbol.asyncIterator is not defined.");var i=t.apply(n,e||[]),r,s=[];return r=Object.create((typeof AsyncIterator=="function"?AsyncIterator:Object).prototype),a("next"),a("throw"),a("return",o),r[Symbol.asyncIterator]=function(){return this},r;function o(h){return function(g){return Promise.resolve(g).then(h,f)}}function a(h,g){i[h]&&(r[h]=function(x){return new Promise(function(m,p){s.push([h,x,m,p])>1||c(h,x)})},g&&(r[h]=g(r[h])))}function c(h,g){try{l(i[h](g))}catch(x){d(s[0][3],x)}}function l(h){h.value instanceof us?Promise.resolve(h.value.v).then(u,f):d(s[0][2],h)}function u(h){c("next",h)}function f(h){c("throw",h)}function d(h,g){h(g),s.shift(),s.length&&c(s[0][0],s[0][1])}}function h_(n){if(!Symbol.asyncIterator)throw new TypeError("Symbol.asyncIterator is not defined.");var e=n[Symbol.asyncIterator],t;return e?e.call(n):(n=typeof u_=="function"?u_(n):n[Symbol.iterator](),t={},i("next"),i("throw"),i("return"),t[Symbol.asyncIterator]=function(){return this},t);function i(s){t[s]=n[s]&&function(o){return new Promise(function(a,c){o=n[s](o),r(a,c,o.done,o.value)})}}function r(s,o,a,c){Promise.resolve(c).then(function(l){s({value:l,done:a})},o)}}var Dl=n=>n&&typeof n.length=="number"&&typeof n!="function";function Al(n){return He(n?.then)}function Il(n){return He(n[Ks])}function Rl(n){return Symbol.asyncIterator&&He(n?.[Symbol.asyncIterator])}function Nl(n){return new TypeError(`You provided ${n!==null&&typeof n=="object"?"an invalid object":`'${n}'`} where a stream was expected. You can provide an Observable, Promise, ReadableStream, Array, AsyncIterable, or Iterable.`)}function Tw(){return typeof Symbol!="function"||!Symbol.iterator?"@@iterator":Symbol.iterator}var Pl=Tw();function Ol(n){return He(n?.[Pl])}function Fl(n){return f_(this,arguments,function*(){let t=n.getReader();try{for(;;){let{value:i,done:r}=yield us(t.read());if(r)return yield us(void 0);yield yield us(i)}}finally{t.releaseLock()}})}function Ll(n){return He(n?.getReader)}function Xt(n){if(n instanceof yt)return n;if(n!=null){if(Il(n))return Dw(n);if(Dl(n))return Aw(n);if(Al(n))return Iw(n);if(Rl(n))return p_(n);if(Ol(n))return Rw(n);if(Ll(n))return Nw(n)}throw Nl(n)}function Dw(n){return new yt(e=>{let t=n[Ks]();if(He(t.subscribe))return t.subscribe(e);throw new TypeError("Provided object does not correctly implement Symbol.observable")})}function Aw(n){return new yt(e=>{for(let t=0;t<n.length&&!e.closed;t++)e.next(n[t]);e.complete()})}function Iw(n){return new yt(e=>{n.then(t=>{e.closed||(e.next(t),e.complete())},t=>e.error(t)).then(null,El)})}function Rw(n){return new yt(e=>{for(let t of n)if(e.next(t),e.closed)return;e.complete()})}function p_(n){return new yt(e=>{Pw(n,e).catch(t=>e.error(t))})}function Nw(n){return p_(Fl(n))}function Pw(n,e){var t,i,r,s;return d_(this,void 0,void 0,function*(){try{for(t=h_(n);i=yield t.next(),!i.done;){let o=i.value;if(e.next(o),e.closed)return}}catch(o){r={error:o}}finally{try{i&&!i.done&&(s=t.return)&&(yield s.call(t))}finally{if(r)throw r.error}}e.complete()})}function Rn(n,e,t,i=0,r=!1){let s=e.schedule(function(){t(),r?n.add(this.schedule(null,i)):this.unsubscribe()},i);if(n.add(s),!r)return s}function kl(n,e=0){return dt((t,i)=>{t.subscribe(ot(i,r=>Rn(i,n,()=>i.next(r),e),()=>Rn(i,n,()=>i.complete(),e),r=>Rn(i,n,()=>i.error(r),e)))})}function Ul(n,e=0){return dt((t,i)=>{i.add(n.schedule(()=>t.subscribe(i),e))})}function m_(n,e){return Xt(n).pipe(Ul(e),kl(e))}function g_(n,e){return Xt(n).pipe(Ul(e),kl(e))}function v_(n,e){return new yt(t=>{let i=0;return e.schedule(function(){i===n.length?t.complete():(t.next(n[i++]),t.closed||this.schedule())})})}function y_(n,e){return new yt(t=>{let i;return Rn(t,e,()=>{i=n[Pl](),Rn(t,e,()=>{let r,s;try{({value:r,done:s}=i.next())}catch(o){t.error(o);return}s?t.complete():t.next(r)},0,!0)}),()=>He(i?.return)&&i.return()})}function Bl(n,e){if(!n)throw new Error("Iterable cannot be null");return new yt(t=>{Rn(t,e,()=>{let i=n[Symbol.asyncIterator]();Rn(t,e,()=>{i.next().then(r=>{r.done?t.complete():t.next(r.value)})},0,!0)})})}function __(n,e){return Bl(Fl(n),e)}function x_(n,e){if(n!=null){if(Il(n))return m_(n,e);if(Dl(n))return v_(n,e);if(Al(n))return g_(n,e);if(Rl(n))return Bl(n,e);if(Ol(n))return y_(n,e);if(Ll(n))return __(n,e)}throw Nl(n)}function Vt(n,e){return e?x_(n,e):Xt(n)}function ze(...n){let e=Dr(n);return Vt(n,e)}function to(n,e){let t=He(n)?n:()=>n,i=r=>r.error(t());return new yt(e?r=>e.schedule(i,0,r):i)}function cp(n){return!!n&&(n instanceof yt||He(n.lift)&&He(n.subscribe))}var Zi=Xs(n=>function(){n(this),this.name="EmptyError",this.message="no elements in sequence"});function lt(n,e){return dt((t,i)=>{let r=0;t.subscribe(ot(i,s=>{i.next(n.call(e,s,r++))}))})}var{isArray:Ow}=Array;function Fw(n,e){return Ow(e)?n(...e):n(e)}function Vl(n){return lt(e=>Fw(n,e))}var{isArray:Lw}=Array,{getPrototypeOf:kw,prototype:Uw,keys:Bw}=Object;function Hl(n){if(n.length===1){let e=n[0];if(Lw(e))return{args:e,keys:null};if(Vw(e)){let t=Bw(e);return{args:t.map(i=>e[i]),keys:t}}}return{args:n,keys:null}}function Vw(n){return n&&typeof n=="object"&&kw(n)===Uw}function zl(n,e){return n.reduce((t,i,r)=>(t[i]=e[r],t),{})}function Gl(...n){let e=Dr(n),t=Tl(n),{args:i,keys:r}=Hl(n);if(i.length===0)return Vt([],e);let s=new yt(Hw(i,e,r?o=>zl(r,o):Vn));return t?s.pipe(Vl(t)):s}function Hw(n,e,t=Vn){return i=>{M_(e,()=>{let{length:r}=n,s=new Array(r),o=r,a=r;for(let c=0;c<r;c++)M_(e,()=>{let l=Vt(n[c],e),u=!1;l.subscribe(ot(i,f=>{s[c]=f,u||(u=!0,a--),a||i.next(t(s.slice()))},()=>{--o||i.complete()}))},i)},i)}}function M_(n,e,t){n?Rn(t,n,e):e()}function b_(n,e,t,i,r,s,o,a){let c=[],l=0,u=0,f=!1,d=()=>{f&&!c.length&&!l&&e.complete()},h=x=>l<i?g(x):c.push(x),g=x=>{s&&e.next(x),l++;let m=!1;Xt(t(x,u++)).subscribe(ot(e,p=>{r?.(p),s?h(p):e.next(p)},()=>{m=!0},void 0,()=>{if(m)try{for(l--;c.length&&l<i;){let p=c.shift();o?Rn(e,o,()=>g(p)):g(p)}d()}catch(p){e.error(p)}}))};return n.subscribe(ot(e,h,()=>{f=!0,d()})),()=>{a?.()}}function en(n,e,t=1/0){return He(e)?en((i,r)=>lt((s,o)=>e(i,s,r,o))(Xt(n(i,r))),t):(typeof e=="number"&&(t=e),dt((i,r)=>b_(i,r,n,t)))}function S_(n=1/0){return en(Vn,n)}function E_(){return S_(1)}function no(...n){return E_()(Vt(n,Dr(n)))}function jl(n){return new yt(e=>{Xt(n()).subscribe(e)})}function lp(...n){let e=Tl(n),{args:t,keys:i}=Hl(n),r=new yt(s=>{let{length:o}=t;if(!o){s.complete();return}let a=new Array(o),c=o,l=o;for(let u=0;u<o;u++){let f=!1;Xt(t[u]).subscribe(ot(s,d=>{f||(f=!0,l--),a[u]=d},()=>c--,void 0,()=>{(!c||!f)&&(l||s.next(i?zl(i,a):a),s.complete())}))}});return e?r.pipe(Vl(e)):r}function ai(n,e){return dt((t,i)=>{let r=0;t.subscribe(ot(i,s=>n.call(e,s,r++)&&i.next(s)))})}function Ar(n){return dt((e,t)=>{let i=null,r=!1,s;i=e.subscribe(ot(t,void 0,void 0,o=>{s=Xt(n(o,Ar(n)(e))),i?(i.unsubscribe(),i=null,s.subscribe(t)):r=!0})),r&&(i.unsubscribe(),i=null,s.subscribe(t))})}function w_(n,e,t,i,r){return(s,o)=>{let a=t,c=e,l=0;s.subscribe(ot(o,u=>{let f=l++;c=a?n(c,u,f):(a=!0,u),i&&o.next(c)},r&&(()=>{a&&o.next(c),o.complete()})))}}function io(n,e){return He(e)?en(n,e,1):en(n,1)}function Ir(n){return dt((e,t)=>{let i=!1;e.subscribe(ot(t,r=>{i=!0,t.next(r)},()=>{i||t.next(n),t.complete()}))})}function Ji(n){return n<=0?()=>In:dt((e,t)=>{let i=0;e.subscribe(ot(t,r=>{++i<=n&&(t.next(r),n<=i&&t.complete())}))})}function Wl(n=zw){return dt((e,t)=>{let i=!1;e.subscribe(ot(t,r=>{i=!0,t.next(r)},()=>i?t.complete():t.error(n())))})}function zw(){return new Zi}function Ra(n){return dt((e,t)=>{try{e.subscribe(t)}finally{t.add(n)}})}function Ki(n,e){let t=arguments.length>=2;return i=>i.pipe(n?ai((r,s)=>n(r,s,i)):Vn,Ji(1),t?Ir(e):Wl(()=>new Zi))}function ro(n){return n<=0?()=>In:dt((e,t)=>{let i=[];e.subscribe(ot(t,r=>{i.push(r),n<i.length&&i.shift()},()=>{for(let r of i)t.next(r);t.complete()},void 0,()=>{i=null}))})}function up(n,e){let t=arguments.length>=2;return i=>i.pipe(n?ai((r,s)=>n(r,s,i)):Vn,ro(1),t?Ir(e):Wl(()=>new Zi))}function dp(n,e){return dt(w_(n,e,arguments.length>=2,!0))}function fp(...n){let e=Dr(n);return dt((t,i)=>{(e?no(n,t,e):no(n,t)).subscribe(i)})}function ci(n,e){return dt((t,i)=>{let r=null,s=0,o=!1,a=()=>o&&!r&&i.complete();t.subscribe(ot(i,c=>{r?.unsubscribe();let l=0,u=s++;Xt(n(c,u)).subscribe(r=ot(i,f=>i.next(e?e(c,f,u,l++):f),()=>{r=null,a()}))},()=>{o=!0,a()}))})}function hp(n){return dt((e,t)=>{Xt(n).subscribe(ot(t,()=>t.complete(),Ia)),!t.closed&&e.subscribe(t)})}function dn(n,e,t){let i=He(n)||e||t?{next:n,error:e,complete:t}:n;return i?dt((r,s)=>{var o;(o=i.subscribe)===null||o===void 0||o.call(i);let a=!0;r.subscribe(ot(s,c=>{var l;(l=i.next)===null||l===void 0||l.call(i,c),s.next(c)},()=>{var c;a=!1,(c=i.complete)===null||c===void 0||c.call(i),s.complete()},c=>{var l;a=!1,(l=i.error)===null||l===void 0||l.call(i,c),s.error(c)},()=>{var c,l;a&&((c=i.unsubscribe)===null||c===void 0||c.call(i)),(l=i.finalize)===null||l===void 0||l.call(i)}))}):Vn}var f0="https://angular.dev/best-practices/security#preventing-cross-site-scripting-xss",Ce=class extends Error{code;constructor(e,t){super(jw(e,t)),this.code=e}};function Gw(n){return`NG0${Math.abs(n)}`}function jw(n,e){return`${Gw(n)}${e?": "+e:""}`}var h0=Symbol("InputSignalNode#UNSET"),Ww=tt(le({},xl),{transformFn:void 0,applyValueToInputSignal(n,e){Ta(n,e)}});function p0(n,e){let t=Object.create(Ww);t.value=n,t.transformFn=e?.transform;function i(){if(Ca(t),t.value===h0){let r=null;throw new Ce(-950,r)}return t.value}return i[Jn]=t,i}function Wa(n){return{toString:n}.toString()}var $l="__parameters__";function $w(n){return function(...t){if(n){let i=n(...t);for(let r in i)this[r]=i[r]}}}function m0(n,e,t){return Wa(()=>{let i=$w(e);function r(...s){if(this instanceof r)return i.apply(this,s),this;let o=new r(...s);return a.annotation=o,a;function a(c,l,u){let f=c.hasOwnProperty($l)?c[$l]:Object.defineProperty(c,$l,{value:[]})[$l];for(;f.length<=u;)f.push(null);return(f[u]=f[u]||[]).push(o),c}}return r.prototype.ngMetadataName=n,r.annotationCls=r,r})}function Dt(n){for(let e in n)if(n[e]===Dt)return e;throw Error("Could not find renamed property on target object.")}function qw(n,e){for(let t in e)e.hasOwnProperty(t)&&!n.hasOwnProperty(t)&&(n[t]=e[t])}function Pn(n){if(typeof n=="string")return n;if(Array.isArray(n))return`[${n.map(Pn).join(", ")}]`;if(n==null)return""+n;let e=n.overriddenName||n.name;if(e)return`${e}`;let t=n.toString();if(t==null)return""+t;let i=t.indexOf(`
`);return i>=0?t.slice(0,i):t}function Dp(n,e){return n?e?`${n} ${e}`:n:e||""}var Xw=Dt({__forward_ref__:Dt});function bs(n){return n.__forward_ref__=bs,n.toString=function(){return Pn(this())},n}function An(n){return g0(n)?n():n}function g0(n){return typeof n=="function"&&n.hasOwnProperty(Xw)&&n.__forward_ref__===bs}function Ne(n){return{token:n.token,providedIn:n.providedIn||null,factory:n.factory,value:void 0}}function Ss(n){return{providers:n.providers||[],imports:n.imports||[]}}function Eu(n){return C_(n,y0)||C_(n,_0)}function v0(n){return Eu(n)!==null}function C_(n,e){return n.hasOwnProperty(e)?n[e]:null}function Yw(n){let e=n&&(n[y0]||n[_0]);return e||null}function T_(n){return n&&(n.hasOwnProperty(D_)||n.hasOwnProperty(Zw))?n[D_]:null}var y0=Dt({\u0275prov:Dt}),D_=Dt({\u0275inj:Dt}),_0=Dt({ngInjectableDef:Dt}),Zw=Dt({ngInjectorDef:Dt}),Re=class{_desc;ngMetadataName="InjectionToken";\u0275prov;constructor(e,t){this._desc=e,this.\u0275prov=void 0,typeof t=="number"?this.__NG_ELEMENT_ID__=t:t!==void 0&&(this.\u0275prov=Ne({token:this,providedIn:t.providedIn||"root",factory:t.factory}))}get multi(){return this}toString(){return`InjectionToken ${this._desc}`}};function x0(n){return n&&!!n.\u0275providers}var Jw=Dt({\u0275cmp:Dt}),Kw=Dt({\u0275dir:Dt}),Qw=Dt({\u0275pipe:Dt}),eC=Dt({\u0275mod:Dt}),eu=Dt({\u0275fac:Dt}),Fa=Dt({__NG_ELEMENT_ID__:Dt}),A_=Dt({__NG_ENV_ID__:Dt});function wu(n){return typeof n=="string"?n:n==null?"":String(n)}function tC(n){return typeof n=="function"?n.name||n.toString():typeof n=="object"&&n!=null&&typeof n.type=="function"?n.type.name||n.type.toString():wu(n)}function M0(n,e){throw new Ce(-200,n)}function Sm(n,e){throw new Ce(-201,!1)}var Xe=function(n){return n[n.Default=0]="Default",n[n.Host=1]="Host",n[n.Self=2]="Self",n[n.SkipSelf=4]="SkipSelf",n[n.Optional=8]="Optional",n}(Xe||{}),Ap;function b0(){return Ap}function Kn(n){let e=Ap;return Ap=n,e}function S0(n,e,t){let i=Eu(n);if(i&&i.providedIn=="root")return i.value===void 0?i.value=i.factory():i.value;if(t&Xe.Optional)return null;if(e!==void 0)return e;Sm(n,"Injector")}var nC={},ds=nC,Ip="__NG_DI_FLAG__",tu=class{injector;constructor(e){this.injector=e}retrieve(e,t){let i=t;return this.injector.get(e,i.optional?Ml:ds,i)}},nu="ngTempTokenPath",iC="ngTokenPath",rC=/\n/gm,sC="\u0275",I_="__source";function oC(n,e=Xe.Default){if(Da()===void 0)throw new Ce(-203,!1);if(Da()===null)return S0(n,void 0,e);{let t=Da(),i;return t instanceof tu?i=t.injector:i=t,i.get(n,e&Xe.Optional?null:void 0,e)}}function Ye(n,e=Xe.Default){return(b0()||oC)(An(n),e)}function ge(n,e=Xe.Default){return Ye(n,Cu(e))}function Cu(n){return typeof n>"u"||typeof n=="number"?n:0|(n.optional&&8)|(n.host&&1)|(n.self&&2)|(n.skipSelf&&4)}function Rp(n){let e=[];for(let t=0;t<n.length;t++){let i=An(n[t]);if(Array.isArray(i)){if(i.length===0)throw new Ce(900,!1);let r,s=Xe.Default;for(let o=0;o<i.length;o++){let a=i[o],c=aC(a);typeof c=="number"?c===-1?r=a.token:s|=c:r=a}e.push(Ye(r,s))}else e.push(Ye(i))}return e}function E0(n,e){return n[Ip]=e,n.prototype[Ip]=e,n}function aC(n){return n[Ip]}function cC(n,e,t,i){let r=n[nu];throw e[I_]&&r.unshift(e[I_]),n.message=lC(`
`+n.message,r,t,i),n[iC]=r,n[nu]=null,n}function lC(n,e,t,i=null){n=n&&n.charAt(0)===`
`&&n.charAt(1)==sC?n.slice(2):n;let r=Pn(e);if(Array.isArray(e))r=e.map(Pn).join(" -> ");else if(typeof e=="object"){let s=[];for(let o in e)if(e.hasOwnProperty(o)){let a=e[o];s.push(o+":"+(typeof a=="string"?JSON.stringify(a):Pn(a)))}r=`{${s.join(", ")}}`}return`${t}${i?"("+i+")":""}[${r}]: ${n.replace(rC,`
  `)}`}var uC=E0(m0("Optional"),8);var dC=E0(m0("SkipSelf"),4);function lo(n,e){let t=n.hasOwnProperty(eu);return t?n[eu]:null}function fC(n,e,t){if(n.length!==e.length)return!1;for(let i=0;i<n.length;i++){let r=n[i],s=e[i];if(t&&(r=t(r),s=t(s)),s!==r)return!1}return!0}function hC(n){return n.flat(Number.POSITIVE_INFINITY)}function Em(n,e){n.forEach(t=>Array.isArray(t)?Em(t,e):e(t))}function w0(n,e,t){e>=n.length?n.push(t):n.splice(e,0,t)}function iu(n,e){return e>=n.length-1?n.pop():n.splice(e,1)[0]}function pC(n,e,t,i){let r=n.length;if(r==e)n.push(t,i);else if(r===1)n.push(i,n[0]),n[0]=t;else{for(r--,n.push(n[r-1],n[r]);r>e;){let s=r-2;n[r]=n[s],r--}n[e]=t,n[e+1]=i}}function wm(n,e,t){let i=$a(n,e);return i>=0?n[i|1]=t:(i=~i,pC(n,i,e,t)),i}function pp(n,e){let t=$a(n,e);if(t>=0)return n[t|1]}function $a(n,e){return mC(n,e,1)}function mC(n,e,t){let i=0,r=n.length>>t;for(;r!==i;){let s=i+(r-i>>1),o=n[s<<t];if(e===o)return s<<t;o>e?r=s:i=s+1}return~(r<<t)}var hs={},Nn=[],La=new Re(""),C0=new Re("",-1),T0=new Re(""),ru=class{get(e,t=ds){if(t===ds){let i=new Error(`NullInjectorError: No provider for ${Pn(e)}!`);throw i.name="NullInjectorError",i}return t}};function D0(n,e){let t=n[eC]||null;if(!t&&e===!0)throw new Error(`Type ${Pn(n)} does not have '\u0275mod' property.`);return t}function uo(n){return n[Jw]||null}function gC(n){return n[Kw]||null}function vC(n){return n[Qw]||null}function Cm(n){return{\u0275providers:n}}function yC(...n){return{\u0275providers:A0(!0,n),\u0275fromNgModule:!0}}function A0(n,...e){let t=[],i=new Set,r,s=o=>{t.push(o)};return Em(e,o=>{let a=o;Np(a,s,[],i)&&(r||=[],r.push(a))}),r!==void 0&&I0(r,s),t}function I0(n,e){for(let t=0;t<n.length;t++){let{ngModule:i,providers:r}=n[t];Tm(r,s=>{e(s,i)})}}function Np(n,e,t,i){if(n=An(n),!n)return!1;let r=null,s=T_(n),o=!s&&uo(n);if(!s&&!o){let c=n.ngModule;if(s=T_(c),s)r=c;else return!1}else{if(o&&!o.standalone)return!1;r=n}let a=i.has(r);if(o){if(a)return!1;if(i.add(r),o.dependencies){let c=typeof o.dependencies=="function"?o.dependencies():o.dependencies;for(let l of c)Np(l,e,t,i)}}else if(s){if(s.imports!=null&&!a){i.add(r);let l;try{Em(s.imports,u=>{Np(u,e,t,i)&&(l||=[],l.push(u))})}finally{}l!==void 0&&I0(l,e)}if(!a){let l=lo(r)||(()=>new r);e({provide:r,useFactory:l,deps:Nn},r),e({provide:T0,useValue:r,multi:!0},r),e({provide:La,useValue:()=>Ye(r),multi:!0},r)}let c=s.providers;if(c!=null&&!a){let l=n;Tm(c,u=>{e(u,l)})}}else return!1;return r!==n&&n.providers!==void 0}function Tm(n,e){for(let t of n)x0(t)&&(t=t.\u0275providers),Array.isArray(t)?Tm(t,e):e(t)}var _C=Dt({provide:String,useValue:Dt});function R0(n){return n!==null&&typeof n=="object"&&_C in n}function xC(n){return!!(n&&n.useExisting)}function MC(n){return!!(n&&n.useFactory)}function fo(n){return typeof n=="function"}function bC(n){return!!n.useClass}var Tu=new Re(""),Xl={},R_={},mp;function Dm(){return mp===void 0&&(mp=new ru),mp}var ei=class{},ka=class extends ei{parent;source;scopes;records=new Map;_ngOnDestroyHooks=new Set;_onDestroyHooks=[];get destroyed(){return this._destroyed}_destroyed=!1;injectorDefTypes;constructor(e,t,i,r){super(),this.parent=t,this.source=i,this.scopes=r,Op(e,o=>this.processProvider(o)),this.records.set(C0,so(void 0,this)),r.has("environment")&&this.records.set(ei,so(void 0,this));let s=this.records.get(Tu);s!=null&&typeof s.value=="string"&&this.scopes.add(s.value),this.injectorDefTypes=new Set(this.get(T0,Nn,Xe.Self))}retrieve(e,t){let i=t;return this.get(e,i.optional?Ml:ds,i)}destroy(){Pa(this),this._destroyed=!0;let e=st(null);try{for(let i of this._ngOnDestroyHooks)i.ngOnDestroy();let t=this._onDestroyHooks;this._onDestroyHooks=[];for(let i of t)i()}finally{this.records.clear(),this._ngOnDestroyHooks.clear(),this.injectorDefTypes.clear(),st(e)}}onDestroy(e){return Pa(this),this._onDestroyHooks.push(e),()=>this.removeOnDestroy(e)}runInContext(e){Pa(this);let t=Yi(this),i=Kn(void 0),r;try{return e()}finally{Yi(t),Kn(i)}}get(e,t=ds,i=Xe.Default){if(Pa(this),e.hasOwnProperty(A_))return e[A_](this);i=Cu(i);let r,s=Yi(this),o=Kn(void 0);try{if(!(i&Xe.SkipSelf)){let c=this.records.get(e);if(c===void 0){let l=TC(e)&&Eu(e);l&&this.injectableDefInScope(l)?c=so(Pp(e),Xl):c=null,this.records.set(e,c)}if(c!=null)return this.hydrate(e,c,i)}let a=i&Xe.Self?Dm():this.parent;return t=i&Xe.Optional&&t===ds?null:t,a.get(e,t)}catch(a){if(a.name==="NullInjectorError"){if((a[nu]=a[nu]||[]).unshift(Pn(e)),s)throw a;return cC(a,e,"R3InjectorError",this.source)}else throw a}finally{Kn(o),Yi(s)}}resolveInjectorInitializers(){let e=st(null),t=Yi(this),i=Kn(void 0),r;try{let s=this.get(La,Nn,Xe.Self);for(let o of s)o()}finally{Yi(t),Kn(i),st(e)}}toString(){let e=[],t=this.records;for(let i of t.keys())e.push(Pn(i));return`R3Injector[${e.join(", ")}]`}processProvider(e){e=An(e);let t=fo(e)?e:An(e&&e.provide),i=EC(e);if(!fo(e)&&e.multi===!0){let r=this.records.get(t);r||(r=so(void 0,Xl,!0),r.factory=()=>Rp(r.multi),this.records.set(t,r)),t=e,r.multi.push(e)}this.records.set(t,i)}hydrate(e,t,i){let r=st(null);try{return t.value===R_?M0(Pn(e)):t.value===Xl&&(t.value=R_,t.value=t.factory(void 0,i)),typeof t.value=="object"&&t.value&&CC(t.value)&&this._ngOnDestroyHooks.add(t.value),t.value}finally{st(r)}}injectableDefInScope(e){if(!e.providedIn)return!1;let t=An(e.providedIn);return typeof t=="string"?t==="any"||this.scopes.has(t):this.injectorDefTypes.has(t)}removeOnDestroy(e){let t=this._onDestroyHooks.indexOf(e);t!==-1&&this._onDestroyHooks.splice(t,1)}};function Pp(n){let e=Eu(n),t=e!==null?e.factory:lo(n);if(t!==null)return t;if(n instanceof Re)throw new Ce(204,!1);if(n instanceof Function)return SC(n);throw new Ce(204,!1)}function SC(n){if(n.length>0)throw new Ce(204,!1);let t=Yw(n);return t!==null?()=>t.factory(n):()=>new n}function EC(n){if(R0(n))return so(void 0,n.useValue);{let e=N0(n);return so(e,Xl)}}function N0(n,e,t){let i;if(fo(n)){let r=An(n);return lo(r)||Pp(r)}else if(R0(n))i=()=>An(n.useValue);else if(MC(n))i=()=>n.useFactory(...Rp(n.deps||[]));else if(xC(n))i=(r,s)=>Ye(An(n.useExisting),s!==void 0&&s&Xe.Optional?Xe.Optional:void 0);else{let r=An(n&&(n.useClass||n.provide));if(wC(n))i=()=>new r(...Rp(n.deps));else return lo(r)||Pp(r)}return i}function Pa(n){if(n.destroyed)throw new Ce(205,!1)}function so(n,e,t=!1){return{factory:n,value:e,multi:t?[]:void 0}}function wC(n){return!!n.deps}function CC(n){return n!==null&&typeof n=="object"&&typeof n.ngOnDestroy=="function"}function TC(n){return typeof n=="function"||typeof n=="object"&&n instanceof Re}function Op(n,e){for(let t of n)Array.isArray(t)?Op(t,e):t&&x0(t)?Op(t.\u0275providers,e):e(t)}function fi(n,e){let t;n instanceof ka?(Pa(n),t=n):t=new tu(n);let i,r=Yi(t),s=Kn(void 0);try{return e()}finally{Yi(r),Kn(s)}}function DC(){return b0()!==void 0||Da()!=null}function AC(n){return typeof n=="function"}var sr=0,Qe=1,Ge=2,vn=3,di=4,hi=5,su=6,ou=7,On=8,ho=9,Qi=10,Yt=11,Ua=12,N_=13,yo=14,Ai=15,ps=16,oo=17,er=18,Du=19,P0=20,Rr=21,gp=22,au=23,Qn=24,vp=25,tr=26,O0=1;var ms=7,cu=8,po=9,Hn=10;function Nr(n){return Array.isArray(n)&&typeof n[O0]=="object"}function or(n){return Array.isArray(n)&&n[O0]===!0}function F0(n){return(n.flags&4)!==0}function _o(n){return n.componentOffset>-1}function Am(n){return(n.flags&1)===1}function Ii(n){return!!n.template}function lu(n){return(n[Ge]&512)!==0}function xo(n){return(n[Ge]&256)===256}var Fp=class{previousValue;currentValue;firstChange;constructor(e,t,i){this.previousValue=e,this.currentValue=t,this.firstChange=i}isFirstChange(){return this.firstChange}};function L0(n,e,t,i){e!==null?e.applyValueToInputSignal(e,i):n[t]=i}var Mo=(()=>{let n=()=>k0;return n.ngInherit=!0,n})();function k0(n){return n.type.prototype.ngOnChanges&&(n.setInput=RC),IC}function IC(){let n=B0(this),e=n?.current;if(e){let t=n.previous;if(t===hs)n.previous=e;else for(let i in e)t[i]=e[i];n.current=null,this.ngOnChanges(e)}}function RC(n,e,t,i,r){let s=this.declaredInputs[i],o=B0(n)||NC(n,{previous:hs,current:null}),a=o.current||(o.current={}),c=o.previous,l=c[s];a[s]=new Fp(l&&l.currentValue,t,c===hs),L0(n,e,r,t)}var U0="__ngSimpleChanges__";function B0(n){return n[U0]||null}function NC(n,e){return n[U0]=e}var P_=null;var Nt=function(n,e=null,t){P_?.(n,e,t)},PC="svg",OC="math";function Ri(n){for(;Array.isArray(n);)n=n[sr];return n}function V0(n,e){return Ri(e[n])}function Oi(n,e){return Ri(e[n.index])}function H0(n,e){return n.data[e]}function Ni(n,e){let t=e[n];return Nr(t)?t:t[sr]}function FC(n){return(n[Ge]&4)===4}function Im(n){return(n[Ge]&128)===128}function LC(n){return or(n[vn])}function uu(n,e){return e==null?null:n[e]}function z0(n){n[oo]=0}function G0(n){n[Ge]&1024||(n[Ge]|=1024,Im(n)&&Iu(n))}function kC(n,e){for(;n>0;)e=e[yo],n--;return e}function Au(n){return!!(n[Ge]&9216||n[Qn]?.dirty)}function Lp(n){n[Qi].changeDetectionScheduler?.notify(8),n[Ge]&64&&(n[Ge]|=1024),Au(n)&&Iu(n)}function Iu(n){n[Qi].changeDetectionScheduler?.notify(0);let e=gs(n);for(;e!==null&&!(e[Ge]&8192||(e[Ge]|=8192,!Im(e)));)e=gs(e)}function j0(n,e){if(xo(n))throw new Ce(911,!1);n[Rr]===null&&(n[Rr]=[]),n[Rr].push(e)}function UC(n,e){if(n[Rr]===null)return;let t=n[Rr].indexOf(e);t!==-1&&n[Rr].splice(t,1)}function gs(n){let e=n[vn];return or(e)?e[vn]:e}function Rm(n){return n[ou]??=[]}function Nm(n){return n.cleanup??=[]}function BC(n,e,t,i){let r=Rm(e);r.push(t),n.firstCreatePass&&Nm(n).push(i,r.length-1)}var nt={lFrame:Q0(null),bindingsEnabled:!0,skipHydrationRootTNode:null};var kp=!1;function VC(){return nt.lFrame.elementDepthCount}function HC(){nt.lFrame.elementDepthCount++}function zC(){nt.lFrame.elementDepthCount--}function W0(){return nt.bindingsEnabled}function GC(){return nt.skipHydrationRootTNode!==null}function jC(n){return nt.skipHydrationRootTNode===n}function WC(){nt.skipHydrationRootTNode=null}function wt(){return nt.lFrame.lView}function yn(){return nt.lFrame.tView}function pi(n){return nt.lFrame.contextLView=n,n[On]}function mi(n){return nt.lFrame.contextLView=null,n}function ti(){let n=$0();for(;n!==null&&n.type===64;)n=n.parent;return n}function $0(){return nt.lFrame.currentTNode}function $C(){let n=nt.lFrame,e=n.currentTNode;return n.isParent?e:e.parent}function qa(n,e){let t=nt.lFrame;t.currentTNode=n,t.isParent=e}function q0(){return nt.lFrame.isParent}function qC(){nt.lFrame.isParent=!1}function X0(){return kp}function O_(n){let e=kp;return kp=n,e}function XC(n){return nt.lFrame.bindingIndex=n}function Ru(){return nt.lFrame.bindingIndex++}function Y0(n){let e=nt.lFrame,t=e.bindingIndex;return e.bindingIndex=e.bindingIndex+n,t}function YC(){return nt.lFrame.inI18n}function ZC(n,e){let t=nt.lFrame;t.bindingIndex=t.bindingRootIndex=n,Up(e)}function JC(){return nt.lFrame.currentDirectiveIndex}function Up(n){nt.lFrame.currentDirectiveIndex=n}function KC(n){let e=nt.lFrame.currentDirectiveIndex;return e===-1?null:n[e]}function Z0(){return nt.lFrame.currentQueryIndex}function Pm(n){nt.lFrame.currentQueryIndex=n}function QC(n){let e=n[Qe];return e.type===2?e.declTNode:e.type===1?n[hi]:null}function J0(n,e,t){if(t&Xe.SkipSelf){let r=e,s=n;for(;r=r.parent,r===null&&!(t&Xe.Host);)if(r=QC(s),r===null||(s=s[yo],r.type&10))break;if(r===null)return!1;e=r,n=s}let i=nt.lFrame=K0();return i.currentTNode=e,i.lView=n,!0}function Om(n){let e=K0(),t=n[Qe];nt.lFrame=e,e.currentTNode=t.firstChild,e.lView=n,e.tView=t,e.contextLView=n,e.bindingIndex=t.bindingStartIndex,e.inI18n=!1}function K0(){let n=nt.lFrame,e=n===null?null:n.child;return e===null?Q0(n):e}function Q0(n){let e={currentTNode:null,isParent:!0,lView:null,tView:null,selectedIndex:-1,contextLView:null,elementDepthCount:0,currentNamespace:null,currentDirectiveIndex:-1,bindingRootIndex:-1,bindingIndex:-1,currentQueryIndex:0,parent:n,child:null,inI18n:!1};return n!==null&&(n.child=e),e}function ex(){let n=nt.lFrame;return nt.lFrame=n.parent,n.currentTNode=null,n.lView=null,n}var tx=ex;function Fm(){let n=ex();n.isParent=!0,n.tView=null,n.selectedIndex=-1,n.contextLView=null,n.elementDepthCount=0,n.currentDirectiveIndex=-1,n.currentNamespace=null,n.bindingRootIndex=-1,n.bindingIndex=-1,n.currentQueryIndex=0}function eT(n){return(nt.lFrame.contextLView=kC(n,nt.lFrame.contextLView))[On]}function Es(){return nt.lFrame.selectedIndex}function vs(n){nt.lFrame.selectedIndex=n}function Lm(){let n=nt.lFrame;return H0(n.tView,n.selectedIndex)}function tT(){return nt.lFrame.currentNamespace}var nx=!0;function km(){return nx}function Um(n){nx=n}function nT(n,e,t){let{ngOnChanges:i,ngOnInit:r,ngDoCheck:s}=e.type.prototype;if(i){let o=k0(e);(t.preOrderHooks??=[]).push(n,o),(t.preOrderCheckHooks??=[]).push(n,o)}r&&(t.preOrderHooks??=[]).push(0-n,r),s&&((t.preOrderHooks??=[]).push(n,s),(t.preOrderCheckHooks??=[]).push(n,s))}function ix(n,e){for(let t=e.directiveStart,i=e.directiveEnd;t<i;t++){let s=n.data[t].type.prototype,{ngAfterContentInit:o,ngAfterContentChecked:a,ngAfterViewInit:c,ngAfterViewChecked:l,ngOnDestroy:u}=s;o&&(n.contentHooks??=[]).push(-t,o),a&&((n.contentHooks??=[]).push(t,a),(n.contentCheckHooks??=[]).push(t,a)),c&&(n.viewHooks??=[]).push(-t,c),l&&((n.viewHooks??=[]).push(t,l),(n.viewCheckHooks??=[]).push(t,l)),u!=null&&(n.destroyHooks??=[]).push(t,u)}}function Yl(n,e,t){rx(n,e,3,t)}function Zl(n,e,t,i){(n[Ge]&3)===t&&rx(n,e,t,i)}function yp(n,e){let t=n[Ge];(t&3)===e&&(t&=16383,t+=1,n[Ge]=t)}function rx(n,e,t,i){let r=i!==void 0?n[oo]&65535:0,s=i??-1,o=e.length-1,a=0;for(let c=r;c<o;c++)if(typeof e[c+1]=="number"){if(a=e[c],i!=null&&a>=i)break}else e[c]<0&&(n[oo]+=65536),(a<s||s==-1)&&(iT(n,t,e,c),n[oo]=(n[oo]&4294901760)+c+2),c++}function F_(n,e){Nt(4,n,e);let t=st(null);try{e.call(n)}finally{st(t),Nt(5,n,e)}}function iT(n,e,t,i){let r=t[i]<0,s=t[i+1],o=r?-t[i]:t[i],a=n[o];r?n[Ge]>>14<n[oo]>>16&&(n[Ge]&3)===e&&(n[Ge]+=16384,F_(a,s)):F_(a,s)}var co=-1,ys=class{factory;injectImpl;resolving=!1;canSeeViewProviders;multi;componentProviders;index;providerFactory;constructor(e,t,i){this.factory=e,this.canSeeViewProviders=t,this.injectImpl=i}};function rT(n){return(n.flags&8)!==0}function sT(n){return(n.flags&16)!==0}function oT(n,e,t){let i=0;for(;i<t.length;){let r=t[i];if(typeof r=="number"){if(r!==0)break;i++;let s=t[i++],o=t[i++],a=t[i++];n.setAttribute(e,o,a,s)}else{let s=r,o=t[++i];cT(s)?n.setProperty(e,s,o):n.setAttribute(e,s,o),i++}}return i}function aT(n){return n===3||n===4||n===6}function cT(n){return n.charCodeAt(0)===64}function Ba(n,e){if(!(e===null||e.length===0))if(n===null||n.length===0)n=e.slice();else{let t=-1;for(let i=0;i<e.length;i++){let r=e[i];typeof r=="number"?t=r:t===0||(t===-1||t===2?L_(n,t,r,null,e[++i]):L_(n,t,r,null,null))}}return n}function L_(n,e,t,i,r){let s=0,o=n.length;if(e===-1)o=-1;else for(;s<n.length;){let a=n[s++];if(typeof a=="number"){if(a===e){o=-1;break}else if(a>e){o=s-1;break}}}for(;s<n.length;){let a=n[s];if(typeof a=="number")break;if(a===t){r!==null&&(n[s+1]=r);return}s++,r!==null&&s++}o!==-1&&(n.splice(o,0,e),s=o+1),n.splice(s++,0,t),r!==null&&n.splice(s++,0,r)}function sx(n){return n!==co}function du(n){return n&32767}function lT(n){return n>>16}function fu(n,e){let t=lT(n),i=e;for(;t>0;)i=i[yo],t--;return i}var Bp=!0;function k_(n){let e=Bp;return Bp=n,e}var uT=256,ox=uT-1,ax=5,dT=0,Di={};function fT(n,e,t){let i;typeof t=="string"?i=t.charCodeAt(0)||0:t.hasOwnProperty(Fa)&&(i=t[Fa]),i==null&&(i=t[Fa]=dT++);let r=i&ox,s=1<<r;e.data[n+(r>>ax)]|=s}function hu(n,e){let t=cx(n,e);if(t!==-1)return t;let i=e[Qe];i.firstCreatePass&&(n.injectorIndex=e.length,_p(i.data,n),_p(e,null),_p(i.blueprint,null));let r=Bm(n,e),s=n.injectorIndex;if(sx(r)){let o=du(r),a=fu(r,e),c=a[Qe].data;for(let l=0;l<8;l++)e[s+l]=a[o+l]|c[o+l]}return e[s+8]=r,s}function _p(n,e){n.push(0,0,0,0,0,0,0,0,e)}function cx(n,e){return n.injectorIndex===-1||n.parent&&n.parent.injectorIndex===n.injectorIndex||e[n.injectorIndex+8]===null?-1:n.injectorIndex}function Bm(n,e){if(n.parent&&n.parent.injectorIndex!==-1)return n.parent.injectorIndex;let t=0,i=null,r=e;for(;r!==null;){if(i=hx(r),i===null)return co;if(t++,r=r[yo],i.injectorIndex!==-1)return i.injectorIndex|t<<16}return co}function Vp(n,e,t){fT(n,e,t)}function lx(n,e,t){if(t&Xe.Optional||n!==void 0)return n;Sm(e,"NodeInjector")}function ux(n,e,t,i){if(t&Xe.Optional&&i===void 0&&(i=null),(t&(Xe.Self|Xe.Host))===0){let r=n[ho],s=Kn(void 0);try{return r?r.get(e,i,t&Xe.Optional):S0(e,i,t&Xe.Optional)}finally{Kn(s)}}return lx(i,e,t)}function dx(n,e,t,i=Xe.Default,r){if(n!==null){if(e[Ge]&2048&&!(i&Xe.Self)){let o=gT(n,e,t,i,Di);if(o!==Di)return o}let s=fx(n,e,t,i,Di);if(s!==Di)return s}return ux(e,t,i,r)}function fx(n,e,t,i,r){let s=pT(t);if(typeof s=="function"){if(!J0(e,n,i))return i&Xe.Host?lx(r,t,i):ux(e,t,i,r);try{let o;if(o=s(i),o==null&&!(i&Xe.Optional))Sm(t);else return o}finally{tx()}}else if(typeof s=="number"){let o=null,a=cx(n,e),c=co,l=i&Xe.Host?e[Ai][hi]:null;for((a===-1||i&Xe.SkipSelf)&&(c=a===-1?Bm(n,e):e[a+8],c===co||!B_(i,!1)?a=-1:(o=e[Qe],a=du(c),e=fu(c,e)));a!==-1;){let u=e[Qe];if(U_(s,a,u.data)){let f=hT(a,e,t,o,i,l);if(f!==Di)return f}c=e[a+8],c!==co&&B_(i,e[Qe].data[a+8]===l)&&U_(s,a,e)?(o=u,a=du(c),e=fu(c,e)):a=-1}}return r}function hT(n,e,t,i,r,s){let o=e[Qe],a=o.data[n+8],c=i==null?_o(a)&&Bp:i!=o&&(a.type&3)!==0,l=r&Xe.Host&&s===a,u=Jl(a,o,t,c,l);return u!==null?Va(e,o,u,a,r):Di}function Jl(n,e,t,i,r){let s=n.providerIndexes,o=e.data,a=s&1048575,c=n.directiveStart,l=n.directiveEnd,u=s>>20,f=i?a:a+u,d=r?a+u:l;for(let h=f;h<d;h++){let g=o[h];if(h<c&&t===g||h>=c&&g.type===t)return h}if(r){let h=o[c];if(h&&Ii(h)&&h.type===t)return c}return null}function Va(n,e,t,i,r){let s=n[t],o=e.data;if(s instanceof ys){let a=s;a.resolving&&M0(tC(o[t]));let c=k_(a.canSeeViewProviders);a.resolving=!0;let l,u=a.injectImpl?Kn(a.injectImpl):null,f=J0(n,i,Xe.Default);try{s=n[t]=a.factory(void 0,r,o,n,i),e.firstCreatePass&&t>=i.directiveStart&&nT(t,o[t],e)}finally{u!==null&&Kn(u),k_(c),a.resolving=!1,tx()}}return s}function pT(n){if(typeof n=="string")return n.charCodeAt(0)||0;let e=n.hasOwnProperty(Fa)?n[Fa]:void 0;return typeof e=="number"?e>=0?e&ox:mT:e}function U_(n,e,t){let i=1<<n;return!!(t[e+(n>>ax)]&i)}function B_(n,e){return!(n&Xe.Self)&&!(n&Xe.Host&&e)}var fs=class{_tNode;_lView;constructor(e,t){this._tNode=e,this._lView=t}get(e,t,i){return dx(this._tNode,this._lView,e,Cu(i),t)}};function mT(){return new fs(ti(),wt())}function bo(n){return Wa(()=>{let e=n.prototype.constructor,t=e[eu]||Hp(e),i=Object.prototype,r=Object.getPrototypeOf(n.prototype).constructor;for(;r&&r!==i;){let s=r[eu]||Hp(r);if(s&&s!==t)return s;r=Object.getPrototypeOf(r)}return s=>new s})}function Hp(n){return g0(n)?()=>{let e=Hp(An(n));return e&&e()}:lo(n)}function gT(n,e,t,i,r){let s=n,o=e;for(;s!==null&&o!==null&&o[Ge]&2048&&!lu(o);){let a=fx(s,o,t,i|Xe.Self,Di);if(a!==Di)return a;let c=s.parent;if(!c){let l=o[P0];if(l){let u=l.get(t,Di,i);if(u!==Di)return u}c=hx(o),o=o[yo]}s=c}return r}function hx(n){let e=n[Qe],t=e.type;return t===2?e.declTNode:t===1?n[hi]:null}function V_(n,e=null,t=null,i){let r=px(n,e,t,i);return r.resolveInjectorInitializers(),r}function px(n,e=null,t=null,i,r=new Set){let s=[t||Nn,yC(n)];return i=i||(typeof n=="object"?void 0:Pn(n)),new ka(s,e||Dm(),i||null,r)}var nr=class n{static THROW_IF_NOT_FOUND=ds;static NULL=new ru;static create(e,t){if(Array.isArray(e))return V_({name:""},t,e,"");{let i=e.name??"";return V_({name:i},e.parent,e.providers,i)}}static \u0275prov=Ne({token:n,providedIn:"any",factory:()=>Ye(C0)});static __NG_ELEMENT_ID__=-1};var vT=new Re("");vT.__NG_ELEMENT_ID__=n=>{let e=ti();if(e===null)throw new Ce(204,!1);if(e.type&2)return e.value;if(n&Xe.Optional)return null;throw new Ce(204,!1)};var mx=!1,Nu=(()=>{class n{static __NG_ELEMENT_ID__=yT;static __NG_ENV_ID__=t=>t}return n})(),zp=class extends Nu{_lView;constructor(e){super(),this._lView=e}onDestroy(e){let t=this._lView;return xo(t)?(e(),()=>{}):(j0(t,e),()=>UC(t,e))}};function yT(){return new zp(wt())}var Ha=class{},Vm=new Re("",{providedIn:"root",factory:()=>!1});var gx=new Re(""),vx=new Re(""),So=(()=>{class n{taskId=0;pendingTasks=new Set;get _hasPendingTasks(){return this.hasPendingTasks.value}hasPendingTasks=new un(!1);add(){this._hasPendingTasks||this.hasPendingTasks.next(!0);let t=this.taskId++;return this.pendingTasks.add(t),t}has(t){return this.pendingTasks.has(t)}remove(t){this.pendingTasks.delete(t),this.pendingTasks.size===0&&this._hasPendingTasks&&this.hasPendingTasks.next(!1)}ngOnDestroy(){this.pendingTasks.clear(),this._hasPendingTasks&&this.hasPendingTasks.next(!1)}static \u0275prov=Ne({token:n,providedIn:"root",factory:()=>new n})}return n})();var Gp=class extends qt{__isAsync;destroyRef=void 0;pendingTasks=void 0;constructor(e=!1){super(),this.__isAsync=e,DC()&&(this.destroyRef=ge(Nu,{optional:!0})??void 0,this.pendingTasks=ge(So,{optional:!0})??void 0)}emit(e){let t=st(null);try{super.next(e)}finally{st(t)}}subscribe(e,t,i){let r=e,s=t||(()=>null),o=i;if(e&&typeof e=="object"){let c=e;r=c.next?.bind(c),s=c.error?.bind(c),o=c.complete?.bind(c)}this.__isAsync&&(s=this.wrapInTimeout(s),r&&(r=this.wrapInTimeout(r)),o&&(o=this.wrapInTimeout(o)));let a=super.subscribe({next:r,error:s,complete:o});return e instanceof $t&&e.add(a),a}wrapInTimeout(e){return t=>{let i=this.pendingTasks?.add();setTimeout(()=>{try{e(t)}finally{i!==void 0&&this.pendingTasks?.remove(i)}})}}},Wt=Gp;function pu(...n){}function yx(n){let e,t;function i(){n=pu;try{t!==void 0&&typeof cancelAnimationFrame=="function"&&cancelAnimationFrame(t),e!==void 0&&clearTimeout(e)}catch{}}return e=setTimeout(()=>{n(),i()}),typeof requestAnimationFrame=="function"&&(t=requestAnimationFrame(()=>{n(),i()})),()=>i()}function H_(n){return queueMicrotask(()=>n()),()=>{n=pu}}var Hm="isAngularZone",mu=Hm+"_ID",_T=0,sn=class n{hasPendingMacrotasks=!1;hasPendingMicrotasks=!1;isStable=!0;onUnstable=new Wt(!1);onMicrotaskEmpty=new Wt(!1);onStable=new Wt(!1);onError=new Wt(!1);constructor(e){let{enableLongStackTrace:t=!1,shouldCoalesceEventChangeDetection:i=!1,shouldCoalesceRunChangeDetection:r=!1,scheduleInRootZone:s=mx}=e;if(typeof Zone>"u")throw new Ce(908,!1);Zone.assertZonePatched();let o=this;o._nesting=0,o._outer=o._inner=Zone.current,Zone.TaskTrackingZoneSpec&&(o._inner=o._inner.fork(new Zone.TaskTrackingZoneSpec)),t&&Zone.longStackTraceZoneSpec&&(o._inner=o._inner.fork(Zone.longStackTraceZoneSpec)),o.shouldCoalesceEventChangeDetection=!r&&i,o.shouldCoalesceRunChangeDetection=r,o.callbackScheduled=!1,o.scheduleInRootZone=s,bT(o)}static isInAngularZone(){return typeof Zone<"u"&&Zone.current.get(Hm)===!0}static assertInAngularZone(){if(!n.isInAngularZone())throw new Ce(909,!1)}static assertNotInAngularZone(){if(n.isInAngularZone())throw new Ce(909,!1)}run(e,t,i){return this._inner.run(e,t,i)}runTask(e,t,i,r){let s=this._inner,o=s.scheduleEventTask("NgZoneEvent: "+r,e,xT,pu,pu);try{return s.runTask(o,t,i)}finally{s.cancelTask(o)}}runGuarded(e,t,i){return this._inner.runGuarded(e,t,i)}runOutsideAngular(e){return this._outer.run(e)}},xT={};function zm(n){if(n._nesting==0&&!n.hasPendingMicrotasks&&!n.isStable)try{n._nesting++,n.onMicrotaskEmpty.emit(null)}finally{if(n._nesting--,!n.hasPendingMicrotasks)try{n.runOutsideAngular(()=>n.onStable.emit(null))}finally{n.isStable=!0}}}function MT(n){if(n.isCheckStableRunning||n.callbackScheduled)return;n.callbackScheduled=!0;function e(){yx(()=>{n.callbackScheduled=!1,jp(n),n.isCheckStableRunning=!0,zm(n),n.isCheckStableRunning=!1})}n.scheduleInRootZone?Zone.root.run(()=>{e()}):n._outer.run(()=>{e()}),jp(n)}function bT(n){let e=()=>{MT(n)},t=_T++;n._inner=n._inner.fork({name:"angular",properties:{[Hm]:!0,[mu]:t,[mu+t]:!0},onInvokeTask:(i,r,s,o,a,c)=>{if(ST(c))return i.invokeTask(s,o,a,c);try{return z_(n),i.invokeTask(s,o,a,c)}finally{(n.shouldCoalesceEventChangeDetection&&o.type==="eventTask"||n.shouldCoalesceRunChangeDetection)&&e(),G_(n)}},onInvoke:(i,r,s,o,a,c,l)=>{try{return z_(n),i.invoke(s,o,a,c,l)}finally{n.shouldCoalesceRunChangeDetection&&!n.callbackScheduled&&!ET(c)&&e(),G_(n)}},onHasTask:(i,r,s,o)=>{i.hasTask(s,o),r===s&&(o.change=="microTask"?(n._hasPendingMicrotasks=o.microTask,jp(n),zm(n)):o.change=="macroTask"&&(n.hasPendingMacrotasks=o.macroTask))},onHandleError:(i,r,s,o)=>(i.handleError(s,o),n.runOutsideAngular(()=>n.onError.emit(o)),!1)})}function jp(n){n._hasPendingMicrotasks||(n.shouldCoalesceEventChangeDetection||n.shouldCoalesceRunChangeDetection)&&n.callbackScheduled===!0?n.hasPendingMicrotasks=!0:n.hasPendingMicrotasks=!1}function z_(n){n._nesting++,n.isStable&&(n.isStable=!1,n.onUnstable.emit(null))}function G_(n){n._nesting--,zm(n)}var Wp=class{hasPendingMicrotasks=!1;hasPendingMacrotasks=!1;isStable=!0;onUnstable=new Wt;onMicrotaskEmpty=new Wt;onStable=new Wt;onError=new Wt;run(e,t,i){return e.apply(t,i)}runGuarded(e,t,i){return e.apply(t,i)}runOutsideAngular(e){return e()}runTask(e,t,i,r){return e.apply(t,i)}};function ST(n){return _x(n,"__ignore_ng_zone__")}function ET(n){return _x(n,"__scheduler_tick__")}function _x(n,e){return!Array.isArray(n)||n.length!==1?!1:n[0]?.data?.[e]===!0}var ir=class{_console=console;handleError(e){this._console.error("ERROR",e)}},wT=new Re("",{providedIn:"root",factory:()=>{let n=ge(sn),e=ge(ir);return t=>n.runOutsideAngular(()=>e.handleError(t))}});function j_(n,e){return p0(n,e)}function CT(n){return p0(h0,n)}var xx=(j_.required=CT,j_);function TT(){return Eo(ti(),wt())}function Eo(n,e){return new Pr(Oi(n,e))}var Pr=(()=>{class n{nativeElement;constructor(t){this.nativeElement=t}static __NG_ELEMENT_ID__=TT}return n})();function DT(n){return n instanceof Pr?n.nativeElement:n}function AT(n){return typeof n=="function"&&n[Jn]!==void 0}function Xa(n,e){let t=Yh(n,e?.equal),i=t[Jn];return t.set=r=>Ta(i,r),t.update=r=>Zh(i,r),t.asReadonly=IT.bind(t),t}function IT(){let n=this[Jn];if(n.readonlyFn===void 0){let e=()=>this();e[Jn]=n,n.readonlyFn=e}return n.readonlyFn}function Mx(n){return AT(n)&&typeof n.set=="function"}function RT(){return this._results[Symbol.iterator]()}var $p=class{_emitDistinctChangesOnly;dirty=!0;_onDirty=void 0;_results=[];_changesDetected=!1;_changes=void 0;length=0;first=void 0;last=void 0;get changes(){return this._changes??=new qt}constructor(e=!1){this._emitDistinctChangesOnly=e}get(e){return this._results[e]}map(e){return this._results.map(e)}filter(e){return this._results.filter(e)}find(e){return this._results.find(e)}reduce(e,t){return this._results.reduce(e,t)}forEach(e){this._results.forEach(e)}some(e){return this._results.some(e)}toArray(){return this._results.slice()}toString(){return this._results.toString()}reset(e,t){this.dirty=!1;let i=hC(e);(this._changesDetected=!fC(this._results,i,t))&&(this._results=i,this.length=i.length,this.last=i[this.length-1],this.first=i[0])}notifyOnChanges(){this._changes!==void 0&&(this._changesDetected||!this._emitDistinctChangesOnly)&&this._changes.next(this)}onDirty(e){this._onDirty=e}setDirty(){this.dirty=!0,this._onDirty?.()}destroy(){this._changes!==void 0&&(this._changes.complete(),this._changes.unsubscribe())}[Symbol.iterator]=RT};function bx(n){return(n.flags&128)===128}var Sx=function(n){return n[n.OnPush=0]="OnPush",n[n.Default=1]="Default",n}(Sx||{}),Ex=new Map,NT=0;function PT(){return NT++}function OT(n){Ex.set(n[Du],n)}function qp(n){Ex.delete(n[Du])}var W_="__ngContext__";function Ya(n,e){Nr(e)?(n[W_]=e[Du],OT(e)):n[W_]=e}function wx(n){return Tx(n[Ua])}function Cx(n){return Tx(n[di])}function Tx(n){for(;n!==null&&!or(n);)n=n[di];return n}var Xp;function Dx(n){Xp=n}function FT(){if(Xp!==void 0)return Xp;if(typeof document<"u")return document;throw new Ce(210,!1)}var Gm=new Re("",{providedIn:"root",factory:()=>LT}),LT="ng",jm=new Re(""),ws=new Re("",{providedIn:"platform",factory:()=>"unknown"});var Wm=new Re("",{providedIn:"root",factory:()=>FT().body?.querySelector("[ngCspNonce]")?.getAttribute("ngCspNonce")||null});var kT="h",UT="b";var Ax=!1,BT=new Re("",{providedIn:"root",factory:()=>Ax});var Ix=function(n){return n[n.CHANGE_DETECTION=0]="CHANGE_DETECTION",n[n.AFTER_NEXT_RENDER=1]="AFTER_NEXT_RENDER",n}(Ix||{}),Pu=new Re(""),$_=new Set;function $m(n){$_.has(n)||($_.add(n),performance?.mark?.("mark_feature_usage",{detail:{feature:n}}))}var VT=(()=>{class n{impl=null;execute(){this.impl?.execute()}static \u0275prov=Ne({token:n,providedIn:"root",factory:()=>new n})}return n})();var HT=(n,e,t,i)=>{};function zT(n,e,t,i){HT(n,e,t,i)}var GT=()=>null;function Rx(n,e,t=!1){return GT(n,e,t)}function Nx(n,e){let t=n.contentQueries;if(t!==null){let i=st(null);try{for(let r=0;r<t.length;r+=2){let s=t[r],o=t[r+1];if(o!==-1){let a=n.data[o];Pm(s),a.contentQueries(2,e[o],o)}}}finally{st(i)}}}function Yp(n,e,t){Pm(0);let i=st(null);try{e(n,t)}finally{st(i)}}function Px(n,e,t){if(F0(e)){let i=st(null);try{let r=e.directiveStart,s=e.directiveEnd;for(let o=r;o<s;o++){let a=n.data[o];if(a.contentQueries){let c=t[o];a.contentQueries(1,c,o)}}}finally{st(i)}}}var Pi=function(n){return n[n.Emulated=0]="Emulated",n[n.None=2]="None",n[n.ShadowDom=3]="ShadowDom",n}(Pi||{});var gu=class{changingThisBreaksApplicationSecurity;constructor(e){this.changingThisBreaksApplicationSecurity=e}toString(){return`SafeValue must use [property]=binding: ${this.changingThisBreaksApplicationSecurity} (see ${f0})`}};function qm(n){return n instanceof gu?n.changingThisBreaksApplicationSecurity:n}function jT(n,e){let t=WT(n);if(t!=null&&t!==e){if(t==="ResourceURL"&&e==="URL")return!0;throw new Error(`Required a safe ${e}, got a ${t} (see ${f0})`)}return t===e}function WT(n){return n instanceof gu&&n.getTypeName()||null}var $T=/^(?!javascript:)(?:[a-z0-9+.-]+:|[^&:\/?#]*(?:[\/?#]|$))/i;function qT(n){return n=String(n),n.match($T)?n:"unsafe:"+n}function XT(n,e){return n.createText(e)}function YT(n,e,t){n.setValue(e,t)}function Ox(n,e,t){return n.createElement(e,t)}function vu(n,e,t,i,r){n.insertBefore(e,t,i,r)}function Fx(n,e,t){n.appendChild(e,t)}function q_(n,e,t,i,r){i!==null?vu(n,e,t,i,r):Fx(n,e,t)}function ZT(n,e,t){n.removeChild(null,e,t)}function JT(n,e,t){n.setAttribute(e,"style",t)}function KT(n,e,t){t===""?n.removeAttribute(e,"class"):n.setAttribute(e,"class",t)}function Lx(n,e,t){let{mergedAttrs:i,classes:r,styles:s}=t;i!==null&&oT(n,e,i),r!==null&&KT(n,e,r),s!==null&&JT(n,e,s)}var kx=function(n){return n[n.NONE=0]="NONE",n[n.HTML=1]="HTML",n[n.STYLE=2]="STYLE",n[n.SCRIPT=3]="SCRIPT",n[n.URL=4]="URL",n[n.RESOURCE_URL=5]="RESOURCE_URL",n}(kx||{});function Cs(n){let e=QT();return e?e.sanitize(kx.URL,n)||"":jT(n,"URL")?qm(n):qT(wu(n))}function QT(){let n=wt();return n&&n[Qi].sanitizer}function Ou(n){return n.ownerDocument.defaultView}function Ux(n){return n instanceof Function?n():n}function eD(n,e,t){let i=n.length;for(;;){let r=n.indexOf(e,t);if(r===-1)return r;if(r===0||n.charCodeAt(r-1)<=32){let s=e.length;if(r+s===i||n.charCodeAt(r+s)<=32)return r}t=r+1}}var Bx="ng-template";function tD(n,e,t,i){let r=0;if(i){for(;r<e.length&&typeof e[r]=="string";r+=2)if(e[r]==="class"&&eD(e[r+1].toLowerCase(),t,0)!==-1)return!0}else if(Xm(n))return!1;if(r=e.indexOf(1,r),r>-1){let s;for(;++r<e.length&&typeof(s=e[r])=="string";)if(s.toLowerCase()===t)return!0}return!1}function Xm(n){return n.type===4&&n.value!==Bx}function nD(n,e,t){let i=n.type===4&&!t?Bx:n.value;return e===i}function iD(n,e,t){let i=4,r=n.attrs,s=r!==null?oD(r):0,o=!1;for(let a=0;a<e.length;a++){let c=e[a];if(typeof c=="number"){if(!o&&!li(i)&&!li(c))return!1;if(o&&li(c))continue;o=!1,i=c|i&1;continue}if(!o)if(i&4){if(i=2|i&1,c!==""&&!nD(n,c,t)||c===""&&e.length===1){if(li(i))return!1;o=!0}}else if(i&8){if(r===null||!tD(n,r,c,t)){if(li(i))return!1;o=!0}}else{let l=e[++a],u=rD(c,r,Xm(n),t);if(u===-1){if(li(i))return!1;o=!0;continue}if(l!==""){let f;if(u>s?f="":f=r[u+1].toLowerCase(),i&2&&l!==f){if(li(i))return!1;o=!0}}}}return li(i)||o}function li(n){return(n&1)===0}function rD(n,e,t,i){if(e===null)return-1;let r=0;if(i||!t){let s=!1;for(;r<e.length;){let o=e[r];if(o===n)return r;if(o===3||o===6)s=!0;else if(o===1||o===2){let a=e[++r];for(;typeof a=="string";)a=e[++r];continue}else{if(o===4)break;if(o===0){r+=4;continue}}r+=s?1:2}return-1}else return aD(e,n)}function sD(n,e,t=!1){for(let i=0;i<e.length;i++)if(iD(n,e[i],t))return!0;return!1}function oD(n){for(let e=0;e<n.length;e++){let t=n[e];if(aT(t))return e}return n.length}function aD(n,e){let t=n.indexOf(4);if(t>-1)for(t++;t<n.length;){let i=n[t];if(typeof i=="number")return-1;if(i===e)return t;t++}return-1}function X_(n,e){return n?":not("+e.trim()+")":e}function cD(n){let e=n[0],t=1,i=2,r="",s=!1;for(;t<n.length;){let o=n[t];if(typeof o=="string")if(i&2){let a=n[++t];r+="["+o+(a.length>0?'="'+a+'"':"")+"]"}else i&8?r+="."+o:i&4&&(r+=" "+o);else r!==""&&!li(o)&&(e+=X_(s,r),r=""),i=o,s=s||!li(i);t++}return r!==""&&(e+=X_(s,r)),e}function lD(n){return n.map(cD).join(",")}function uD(n){let e=[],t=[],i=1,r=2;for(;i<n.length;){let s=n[i];if(typeof s=="string")r===2?s!==""&&e.push(s,n[++i]):r===8&&t.push(s);else{if(!li(r))break;r=s}i++}return t.length&&e.push(1,...t),e}var Or={};function Ym(n,e,t,i,r,s,o,a,c,l,u){let f=tr+i,d=f+r,h=dD(f,d),g=typeof l=="function"?l():l;return h[Qe]={type:n,blueprint:h,template:t,queries:null,viewQuery:a,declTNode:e,data:h.slice().fill(null,f),bindingStartIndex:f,expandoStartIndex:d,hostBindingOpCodes:null,firstCreatePass:!0,firstUpdatePass:!0,staticViewQueries:!1,staticContentQueries:!1,preOrderHooks:null,preOrderCheckHooks:null,contentHooks:null,contentCheckHooks:null,viewHooks:null,viewCheckHooks:null,destroyHooks:null,cleanup:null,contentQueries:null,components:null,directiveRegistry:typeof s=="function"?s():s,pipeRegistry:typeof o=="function"?o():o,firstChild:null,schemas:c,consts:g,incompleteFirstPass:!1,ssrId:u}}function dD(n,e){let t=[];for(let i=0;i<e;i++)t.push(i<n?null:Or);return t}function fD(n){let e=n.tView;return e===null||e.incompleteFirstPass?n.tView=Ym(1,null,n.template,n.decls,n.vars,n.directiveDefs,n.pipeDefs,n.viewQuery,n.schemas,n.consts,n.id):e}function Zm(n,e,t,i,r,s,o,a,c,l,u){let f=e.blueprint.slice();return f[sr]=r,f[Ge]=i|4|128|8|64|1024,(l!==null||n&&n[Ge]&2048)&&(f[Ge]|=2048),z0(f),f[vn]=f[yo]=n,f[On]=t,f[Qi]=o||n&&n[Qi],f[Yt]=a||n&&n[Yt],f[ho]=c||n&&n[ho]||null,f[hi]=s,f[Du]=PT(),f[su]=u,f[P0]=l,f[Ai]=e.type==2?n[Ai]:f,f}function hD(n,e,t){let i=Oi(e,n),r=fD(t),s=n[Qi].rendererFactory,o=Jm(n,Zm(n,r,null,Vx(t),i,e,null,s.createRenderer(i,t),null,null,null));return n[e.index]=o}function Vx(n){let e=16;return n.signals?e=4096:n.onPush&&(e=64),e}function Hx(n,e,t,i){if(t===0)return-1;let r=e.length;for(let s=0;s<t;s++)e.push(i),n.blueprint.push(i),n.data.push(null);return r}function Jm(n,e){return n[Ua]?n[N_][di]=e:n[Ua]=e,n[N_]=e,e}function Pe(n=1){zx(yn(),wt(),Es()+n,!1)}function zx(n,e,t,i){if(!i)if((e[Ge]&3)===3){let s=n.preOrderCheckHooks;s!==null&&Yl(e,s,t)}else{let s=n.preOrderHooks;s!==null&&Zl(e,s,0,t)}vs(t)}var Fu=function(n){return n[n.None=0]="None",n[n.SignalBased=1]="SignalBased",n[n.HasDecoratorInputTransform=2]="HasDecoratorInputTransform",n}(Fu||{});function Zp(n,e,t,i){let r=st(null);try{let[s,o,a]=n.inputs[t],c=null;(o&Fu.SignalBased)!==0&&(c=e[s][Jn]),c!==null&&c.transformFn!==void 0?i=c.transformFn(i):a!==null&&(i=a.call(e,i)),n.setInput!==null?n.setInput(e,c,i,t,s):L0(e,c,s,i)}finally{st(r)}}function Gx(n,e,t,i,r){let s=Es(),o=i&2;try{vs(-1),o&&e.length>tr&&zx(n,e,tr,!1),Nt(o?2:0,r),t(i,r)}finally{vs(s),Nt(o?3:1,r)}}function Km(n,e,t){_D(n,e,t),(t.flags&64)===64&&xD(n,e,t)}function jx(n,e,t=Oi){let i=e.localNames;if(i!==null){let r=e.index+1;for(let s=0;s<i.length;s+=2){let o=i[s+1],a=o===-1?t(e,n):n[o];n[r++]=a}}}function pD(n,e,t,i){let s=i.get(BT,Ax)||t===Pi.ShadowDom,o=n.selectRootElement(e,s);return mD(o),o}function mD(n){gD(n)}var gD=()=>null;function vD(n){return n==="class"?"className":n==="for"?"htmlFor":n==="formaction"?"formAction":n==="innerHtml"?"innerHTML":n==="readonly"?"readOnly":n==="tabindex"?"tabIndex":n}function Wx(n,e,t,i,r,s,o,a){if(!a&&Qm(e,n,t,i,r)){_o(e)&&yD(t,e.index);return}if(e.type&3){let c=Oi(e,t);i=vD(i),r=o!=null?o(r,e.value||"",i):r,s.setProperty(c,i,r)}else e.type&12}function yD(n,e){let t=Ni(e,n);t[Ge]&16||(t[Ge]|=64)}function _D(n,e,t){let i=t.directiveStart,r=t.directiveEnd;_o(t)&&hD(e,t,n.data[i+t.componentOffset]),n.firstCreatePass||hu(t,e);let s=t.initialInputs;for(let o=i;o<r;o++){let a=n.data[o],c=Va(e,n,o,t);if(Ya(c,e),s!==null&&ED(e,o-i,c,a,t,s),Ii(a)){let l=Ni(t.index,e);l[On]=Va(e,n,o,t)}}}function xD(n,e,t){let i=t.directiveStart,r=t.directiveEnd,s=t.index,o=JC();try{vs(s);for(let a=i;a<r;a++){let c=n.data[a],l=e[a];Up(a),(c.hostBindings!==null||c.hostVars!==0||c.hostAttrs!==null)&&MD(c,l)}}finally{vs(-1),Up(o)}}function MD(n,e){n.hostBindings!==null&&n.hostBindings(1,e)}function $x(n,e){let t=n.directiveRegistry,i=null;if(t)for(let r=0;r<t.length;r++){let s=t[r];sD(e,s.selectors,!1)&&(i??=[],Ii(s)?i.unshift(s):i.push(s))}return i}function bD(n,e,t,i,r,s){let o=Oi(n,e);SD(e[Yt],o,s,n.value,t,i,r)}function SD(n,e,t,i,r,s,o){if(s==null)n.removeAttribute(e,r,t);else{let a=o==null?wu(s):o(s,i||"",r);n.setAttribute(e,r,a,t)}}function ED(n,e,t,i,r,s){let o=s[e];if(o!==null)for(let a=0;a<o.length;a+=2){let c=o[a],l=o[a+1];Zp(i,t,c,l)}}function wD(n,e){let t=n[ho],i=t?t.get(ir,null):null;i&&i.handleError(e)}function Qm(n,e,t,i,r){let s=n.inputs?.[i],o=n.hostDirectiveInputs?.[i],a=!1;if(o)for(let c=0;c<o.length;c+=2){let l=o[c],u=o[c+1],f=e.data[l];Zp(f,t[l],u,r),a=!0}if(s)for(let c of s){let l=t[c],u=e.data[c];Zp(u,l,i,r),a=!0}return a}function CD(n,e){let t=Ni(e,n),i=t[Qe];TD(i,t);let r=t[sr];r!==null&&t[su]===null&&(t[su]=Rx(r,t[ho])),Nt(18),eg(i,t,t[On]),Nt(19,t[On])}function TD(n,e){for(let t=e.length;t<n.blueprint.length;t++)e.push(n.blueprint[t])}function eg(n,e,t){Om(e);try{let i=n.viewQuery;i!==null&&Yp(1,i,t);let r=n.template;r!==null&&Gx(n,e,r,1,t),n.firstCreatePass&&(n.firstCreatePass=!1),e[er]?.finishViewCreation(n),n.staticContentQueries&&Nx(n,e),n.staticViewQueries&&Yp(2,n.viewQuery,t);let s=n.components;s!==null&&DD(e,s)}catch(i){throw n.firstCreatePass&&(n.incompleteFirstPass=!0,n.firstCreatePass=!1),i}finally{e[Ge]&=-5,Fm()}}function DD(n,e){for(let t=0;t<e.length;t++)CD(n,e[t])}function AD(n,e,t,i){let r=st(null);try{let s=e.tView,a=n[Ge]&4096?4096:16,c=Zm(n,s,t,a,null,e,null,null,i?.injector??null,i?.embeddedViewInjector??null,i?.dehydratedView??null),l=n[e.index];c[ps]=l;let u=n[er];return u!==null&&(c[er]=u.createEmbeddedView(s)),eg(s,c,t),c}finally{st(r)}}function Y_(n,e){return!e||e.firstChild===null||bx(n)}var ID;function tg(n,e){return ID(n,e)}var rr=function(n){return n[n.Important=1]="Important",n[n.DashCase=2]="DashCase",n}(rr||{});function qx(n){return(n.flags&32)===32}function ao(n,e,t,i,r){if(i!=null){let s,o=!1;or(i)?s=i:Nr(i)&&(o=!0,i=i[sr]);let a=Ri(i);n===0&&t!==null?r==null?Fx(e,t,a):vu(e,t,a,r||null,!0):n===1&&t!==null?vu(e,t,a,r||null,!0):n===2?ZT(e,a,o):n===3&&e.destroyNode(a),s!=null&&zD(e,n,s,t,r)}}function RD(n,e){Xx(n,e),e[sr]=null,e[hi]=null}function ND(n,e,t,i,r,s){i[sr]=r,i[hi]=e,Lu(n,i,t,1,r,s)}function Xx(n,e){e[Qi].changeDetectionScheduler?.notify(9),Lu(n,e,e[Yt],2,null,null)}function PD(n){let e=n[Ua];if(!e)return xp(n[Qe],n);for(;e;){let t=null;if(Nr(e))t=e[Ua];else{let i=e[Hn];i&&(t=i)}if(!t){for(;e&&!e[di]&&e!==n;)Nr(e)&&xp(e[Qe],e),e=e[vn];e===null&&(e=n),Nr(e)&&xp(e[Qe],e),t=e&&e[di]}e=t}}function ng(n,e){let t=n[po],i=t.indexOf(e);t.splice(i,1)}function Yx(n,e){if(xo(e))return;let t=e[Yt];t.destroyNode&&Lu(n,e,t,3,null,null),PD(e)}function xp(n,e){if(xo(e))return;let t=st(null);try{e[Ge]&=-129,e[Ge]|=256,e[Qn]&&$h(e[Qn]),FD(n,e),OD(n,e),e[Qe].type===1&&e[Yt].destroy();let i=e[ps];if(i!==null&&or(e[vn])){i!==e[vn]&&ng(i,e);let r=e[er];r!==null&&r.detachView(n)}qp(e)}finally{st(t)}}function OD(n,e){let t=n.cleanup,i=e[ou];if(t!==null)for(let o=0;o<t.length-1;o+=2)if(typeof t[o]=="string"){let a=t[o+3];a>=0?i[a]():i[-a].unsubscribe(),o+=2}else{let a=i[t[o+1]];t[o].call(a)}i!==null&&(e[ou]=null);let r=e[Rr];if(r!==null){e[Rr]=null;for(let o=0;o<r.length;o++){let a=r[o];a()}}let s=e[au];if(s!==null){e[au]=null;for(let o of s)o.destroy()}}function FD(n,e){let t;if(n!=null&&(t=n.destroyHooks)!=null)for(let i=0;i<t.length;i+=2){let r=e[t[i]];if(!(r instanceof ys)){let s=t[i+1];if(Array.isArray(s))for(let o=0;o<s.length;o+=2){let a=r[s[o]],c=s[o+1];Nt(4,a,c);try{c.call(a)}finally{Nt(5,a,c)}}else{Nt(4,r,s);try{s.call(r)}finally{Nt(5,r,s)}}}}}function LD(n,e,t){return kD(n,e.parent,t)}function kD(n,e,t){let i=e;for(;i!==null&&i.type&168;)e=i,i=e.parent;if(i===null)return t[sr];if(_o(i)){let{encapsulation:r}=n.data[i.directiveStart+i.componentOffset];if(r===Pi.None||r===Pi.Emulated)return null}return Oi(i,t)}function UD(n,e,t){return VD(n,e,t)}function BD(n,e,t){return n.type&40?Oi(n,t):null}var VD=BD,Z_;function ig(n,e,t,i){let r=LD(n,i,e),s=e[Yt],o=i.parent||e[hi],a=UD(o,i,e);if(r!=null)if(Array.isArray(t))for(let c=0;c<t.length;c++)q_(s,r,t[c],a,!1);else q_(s,r,t,a,!1);Z_!==void 0&&Z_(s,i,e,t,r)}function Oa(n,e){if(e!==null){let t=e.type;if(t&3)return Oi(e,n);if(t&4)return Jp(-1,n[e.index]);if(t&8){let i=e.child;if(i!==null)return Oa(n,i);{let r=n[e.index];return or(r)?Jp(-1,r):Ri(r)}}else{if(t&128)return Oa(n,e.next);if(t&32)return tg(e,n)()||Ri(n[e.index]);{let i=Zx(n,e);if(i!==null){if(Array.isArray(i))return i[0];let r=gs(n[Ai]);return Oa(r,i)}else return Oa(n,e.next)}}}return null}function Zx(n,e){if(e!==null){let i=n[Ai][hi],r=e.projection;return i.projection[r]}return null}function Jp(n,e){let t=Hn+n+1;if(t<e.length){let i=e[t],r=i[Qe].firstChild;if(r!==null)return Oa(i,r)}return e[ms]}function rg(n,e,t,i,r,s,o){for(;t!=null;){if(t.type===128){t=t.next;continue}let a=i[t.index],c=t.type;if(o&&e===0&&(a&&Ya(Ri(a),i),t.flags|=2),!qx(t))if(c&8)rg(n,e,t.child,i,r,s,!1),ao(e,n,r,a,s);else if(c&32){let l=tg(t,i),u;for(;u=l();)ao(e,n,r,u,s);ao(e,n,r,a,s)}else c&16?HD(n,e,i,t,r,s):ao(e,n,r,a,s);t=o?t.projectionNext:t.next}}function Lu(n,e,t,i,r,s){rg(t,i,n.firstChild,e,r,s,!1)}function HD(n,e,t,i,r,s){let o=t[Ai],c=o[hi].projection[i.projection];if(Array.isArray(c))for(let l=0;l<c.length;l++){let u=c[l];ao(e,n,r,u,s)}else{let l=c,u=o[vn];bx(i)&&(l.flags|=128),rg(n,e,l,u,r,s,!0)}}function zD(n,e,t,i,r){let s=t[ms],o=Ri(t);s!==o&&ao(e,n,i,s,r);for(let a=Hn;a<t.length;a++){let c=t[a];Lu(c[Qe],c,n,e,i,s)}}function GD(n,e,t,i,r){if(e)r?n.addClass(t,i):n.removeClass(t,i);else{let s=i.indexOf("-")===-1?void 0:rr.DashCase;r==null?n.removeStyle(t,i,s):(typeof r=="string"&&r.endsWith("!important")&&(r=r.slice(0,-10),s|=rr.Important),n.setStyle(t,i,r,s))}}function yu(n,e,t,i,r=!1){for(;t!==null;){if(t.type===128){t=r?t.projectionNext:t.next;continue}let s=e[t.index];s!==null&&i.push(Ri(s)),or(s)&&jD(s,i);let o=t.type;if(o&8)yu(n,e,t.child,i);else if(o&32){let a=tg(t,e),c;for(;c=a();)i.push(c)}else if(o&16){let a=Zx(e,t);if(Array.isArray(a))i.push(...a);else{let c=gs(e[Ai]);yu(c[Qe],c,a,i,!0)}}t=r?t.projectionNext:t.next}return i}function jD(n,e){for(let t=Hn;t<n.length;t++){let i=n[t],r=i[Qe].firstChild;r!==null&&yu(i[Qe],i,r,e)}n[ms]!==n[sr]&&e.push(n[ms])}function Jx(n){if(n[vp]!==null){for(let e of n[vp])e.impl.addSequence(e);n[vp].length=0}}var Kx=[];function WD(n){return n[Qn]??$D(n)}function $D(n){let e=Kx.pop()??Object.create(XD);return e.lView=n,e}function qD(n){n.lView[Qn]!==n&&(n.lView=null,Kx.push(n))}var XD=tt(le({},wa),{consumerIsAlwaysLive:!0,kind:"template",consumerMarkedDirty:n=>{Iu(n.lView)},consumerOnSignalRead(){this.lView[Qn]=this}});function YD(n){let e=n[Qn]??Object.create(ZD);return e.lView=n,e}var ZD=tt(le({},wa),{consumerIsAlwaysLive:!0,kind:"template",consumerMarkedDirty:n=>{let e=gs(n.lView);for(;e&&!Qx(e[Qe]);)e=gs(e);e&&G0(e)},consumerOnSignalRead(){this.lView[Qn]=this}});function Qx(n){return n.type!==2}function eM(n){if(n[au]===null)return;let e=!0;for(;e;){let t=!1;for(let i of n[au])i.dirty&&(t=!0,i.zone===null||Zone.current===i.zone?i.run():i.zone.run(()=>i.run()));e=t&&!!(n[Ge]&8192)}}var JD=100;function tM(n,e=!0,t=0){let r=n[Qi].rendererFactory,s=!1;s||r.begin?.();try{KD(n,t)}catch(o){throw e&&wD(n,o),o}finally{s||r.end?.()}}function KD(n,e){let t=X0();try{O_(!0),Kp(n,e);let i=0;for(;Au(n);){if(i===JD)throw new Ce(103,!1);i++,Kp(n,1)}}finally{O_(t)}}function QD(n,e,t,i){if(xo(e))return;let r=e[Ge],s=!1,o=!1;Om(e);let a=!0,c=null,l=null;s||(Qx(n)?(l=WD(e),c=vl(l)):Vh()===null?(a=!1,l=YD(e),c=vl(l)):e[Qn]&&($h(e[Qn]),e[Qn]=null));try{z0(e),XC(n.bindingStartIndex),t!==null&&Gx(n,e,t,2,i);let u=(r&3)===3;if(!s)if(u){let h=n.preOrderCheckHooks;h!==null&&Yl(e,h,null)}else{let h=n.preOrderHooks;h!==null&&Zl(e,h,0,null),yp(e,0)}if(o||eA(e),eM(e),nM(e,0),n.contentQueries!==null&&Nx(n,e),!s)if(u){let h=n.contentCheckHooks;h!==null&&Yl(e,h)}else{let h=n.contentHooks;h!==null&&Zl(e,h,1),yp(e,1)}nA(n,e);let f=n.components;f!==null&&rM(e,f,0);let d=n.viewQuery;if(d!==null&&Yp(2,d,i),!s)if(u){let h=n.viewCheckHooks;h!==null&&Yl(e,h)}else{let h=n.viewHooks;h!==null&&Zl(e,h,2),yp(e,2)}if(n.firstUpdatePass===!0&&(n.firstUpdatePass=!1),e[gp]){for(let h of e[gp])h();e[gp]=null}s||(Jx(e),e[Ge]&=-73)}catch(u){throw s||Iu(e),u}finally{l!==null&&(jh(l,c),a&&qD(l)),Fm()}}function nM(n,e){for(let t=wx(n);t!==null;t=Cx(t))for(let i=Hn;i<t.length;i++){let r=t[i];iM(r,e)}}function eA(n){for(let e=wx(n);e!==null;e=Cx(e)){if(!(e[Ge]&2))continue;let t=e[po];for(let i=0;i<t.length;i++){let r=t[i];G0(r)}}}function tA(n,e,t){Nt(18);let i=Ni(e,n);iM(i,t),Nt(19,i[On])}function iM(n,e){Im(n)&&Kp(n,e)}function Kp(n,e){let i=n[Qe],r=n[Ge],s=n[Qn],o=!!(e===0&&r&16);if(o||=!!(r&64&&e===0),o||=!!(r&1024),o||=!!(s?.dirty&&Wh(s)),o||=!1,s&&(s.dirty=!1),n[Ge]&=-9217,o)QD(i,n,i.template,n[On]);else if(r&8192){eM(n),nM(n,1);let a=i.components;a!==null&&rM(n,a,1),Jx(n)}}function rM(n,e,t){for(let i=0;i<e.length;i++)tA(n,e[i],t)}function nA(n,e){let t=n.hostBindingOpCodes;if(t!==null)try{for(let i=0;i<t.length;i++){let r=t[i];if(r<0)vs(~r);else{let s=r,o=t[++i],a=t[++i];ZC(o,s);let c=e[s];Nt(24,c),a(2,c),Nt(25,c)}}}finally{vs(-1)}}function sg(n,e){let t=X0()?64:1088;for(n[Qi].changeDetectionScheduler?.notify(e);n;){n[Ge]|=t;let i=gs(n);if(lu(n)&&!i)return n;n=i}return null}function sM(n,e,t,i){return[n,!0,0,e,null,i,null,t,null,null]}function iA(n,e,t,i=!0){let r=e[Qe];if(rA(r,e,n,t),i){let o=Jp(t,n),a=e[Yt],c=a.parentNode(n[ms]);c!==null&&ND(r,n[hi],a,e,c,o)}let s=e[su];s!==null&&s.firstChild!==null&&(s.firstChild=null)}function Qp(n,e){if(n.length<=Hn)return;let t=Hn+e,i=n[t];if(i){let r=i[ps];r!==null&&r!==n&&ng(r,i),e>0&&(n[t-1][di]=i[di]);let s=iu(n,Hn+e);RD(i[Qe],i);let o=s[er];o!==null&&o.detachView(s[Qe]),i[vn]=null,i[di]=null,i[Ge]&=-129}return i}function rA(n,e,t,i){let r=Hn+i,s=t.length;i>0&&(t[r-1][di]=e),i<s-Hn?(e[di]=t[r],w0(t,Hn+i,e)):(t.push(e),e[di]=null),e[vn]=t;let o=e[ps];o!==null&&t!==o&&oM(o,e);let a=e[er];a!==null&&a.insertView(n),Lp(e),e[Ge]|=128}function oM(n,e){let t=n[po],i=e[vn];if(Nr(i))n[Ge]|=2;else{let r=i[vn][Ai];e[Ai]!==r&&(n[Ge]|=2)}t===null?n[po]=[e]:t.push(e)}var za=class{_lView;_cdRefInjectingView;notifyErrorHandler;_appRef=null;_attachedToViewContainer=!1;get rootNodes(){let e=this._lView,t=e[Qe];return yu(t,e,t.firstChild,[])}constructor(e,t,i=!0){this._lView=e,this._cdRefInjectingView=t,this.notifyErrorHandler=i}get context(){return this._lView[On]}set context(e){this._lView[On]=e}get destroyed(){return xo(this._lView)}destroy(){if(this._appRef)this._appRef.detachView(this);else if(this._attachedToViewContainer){let e=this._lView[vn];if(or(e)){let t=e[cu],i=t?t.indexOf(this):-1;i>-1&&(Qp(e,i),iu(t,i))}this._attachedToViewContainer=!1}Yx(this._lView[Qe],this._lView)}onDestroy(e){j0(this._lView,e)}markForCheck(){sg(this._cdRefInjectingView||this._lView,4)}detach(){this._lView[Ge]&=-129}reattach(){Lp(this._lView),this._lView[Ge]|=128}detectChanges(){this._lView[Ge]|=1024,tM(this._lView,this.notifyErrorHandler)}checkNoChanges(){}attachToViewContainerRef(){if(this._appRef)throw new Ce(902,!1);this._attachedToViewContainer=!0}detachFromAppRef(){this._appRef=null;let e=lu(this._lView),t=this._lView[ps];t!==null&&!e&&ng(t,this._lView),Xx(this._lView[Qe],this._lView)}attachToAppRef(e){if(this._attachedToViewContainer)throw new Ce(902,!1);this._appRef=e;let t=lu(this._lView),i=this._lView[ps];i!==null&&!t&&oM(i,this._lView),Lp(this._lView)}};var _s=(()=>{class n{static __NG_ELEMENT_ID__=aA}return n})(),sA=_s,oA=class extends sA{_declarationLView;_declarationTContainer;elementRef;constructor(e,t,i){super(),this._declarationLView=e,this._declarationTContainer=t,this.elementRef=i}get ssrId(){return this._declarationTContainer.tView?.ssrId||null}createEmbeddedView(e,t){return this.createEmbeddedViewImpl(e,t)}createEmbeddedViewImpl(e,t,i){let r=AD(this._declarationLView,this._declarationTContainer,e,{embeddedViewInjector:t,dehydratedView:i});return new za(r)}};function aA(){return og(ti(),wt())}function og(n,e){return n.type&4?new oA(e,n,Eo(n,e)):null}function ag(n,e,t,i,r){let s=n.data[e];if(s===null)s=cA(n,e,t,i,r),YC()&&(s.flags|=32);else if(s.type&64){s.type=t,s.value=i,s.attrs=r;let o=$C();s.injectorIndex=o===null?-1:o.injectorIndex}return qa(s,!0),s}function cA(n,e,t,i,r){let s=$0(),o=q0(),a=o?s:s&&s.parent,c=n.data[e]=uA(n,a,t,e,i,r);return lA(n,c,s,o),c}function lA(n,e,t,i){n.firstChild===null&&(n.firstChild=e),t!==null&&(i?t.child==null&&e.parent!==null&&(t.child=e):t.next===null&&(t.next=e,e.prev=t))}function uA(n,e,t,i,r,s){let o=e?e.injectorIndex:-1,a=0;return GC()&&(a|=128),{type:t,index:i,insertBeforeIndex:null,injectorIndex:o,directiveStart:-1,directiveEnd:-1,directiveStylingLast:-1,componentOffset:-1,propertyBindings:null,flags:a,providerIndexes:0,value:r,attrs:s,mergedAttrs:null,localNames:null,initialInputs:null,inputs:null,hostDirectiveInputs:null,outputs:null,hostDirectiveOutputs:null,directiveToIndex:null,tView:null,next:null,prev:null,projectionNext:null,child:null,parent:e,projection:null,styles:null,stylesWithoutHost:null,residualStyles:void 0,classes:null,classesWithoutHost:null,residualClasses:void 0,classBindings:0,styleBindings:0}}var Oz=new RegExp(`^(\\d+)*(${UT}|${kT})*(.*)`);var dA=()=>null;function J_(n,e){return dA(n,e)}var fA=class{},aM=class{},em=class{resolveComponentFactory(e){throw Error(`No component factory found for ${Pn(e)}.`)}},ku=class{static NULL=new em},mo=class{},wo=(()=>{class n{destroyNode=null;static __NG_ELEMENT_ID__=()=>hA()}return n})();function hA(){let n=wt(),e=ti(),t=Ni(e.index,n);return(Nr(t)?t:n)[Yt]}var pA=(()=>{class n{static \u0275prov=Ne({token:n,providedIn:"root",factory:()=>null})}return n})();var Mp={},tm=class{injector;parentInjector;constructor(e,t){this.injector=e,this.parentInjector=t}get(e,t,i){i=Cu(i);let r=this.injector.get(e,Mp,i);return r!==Mp||t===Mp?r:this.parentInjector.get(e,t,i)}};function K_(n,e,t){let i=t?n.styles:null,r=t?n.classes:null,s=0;if(e!==null)for(let o=0;o<e.length;o++){let a=e[o];if(typeof a=="number")s=a;else if(s==1)r=Dp(r,a);else if(s==2){let c=a,l=e[++o];i=Dp(i,c+": "+l+";")}}t?n.styles=i:n.stylesWithoutHost=i,t?n.classes=r:n.classesWithoutHost=r}function ft(n,e=Xe.Default){let t=wt();if(t===null)return Ye(n,e);let i=ti();return dx(i,t,An(n),e)}function cM(n,e,t,i,r){let s=i===null?null:{"":-1},o=r(n,t);if(o!==null){let a,c=null,l=null,u=gA(o);u===null?a=o:[a,c,l]=u,_A(n,e,t,a,s,c,l)}s!==null&&i!==null&&mA(t,i,s)}function mA(n,e,t){let i=n.localNames=[];for(let r=0;r<e.length;r+=2){let s=t[e[r+1]];if(s==null)throw new Ce(-301,!1);i.push(e[r],s)}}function gA(n){let e=null,t=!1;for(let o=0;o<n.length;o++){let a=n[o];if(o===0&&Ii(a)&&(e=a),a.findHostDirectiveDefs!==null){t=!0;break}}if(!t)return null;let i=null,r=null,s=null;for(let o of n)o.findHostDirectiveDefs!==null&&(i??=[],r??=new Map,s??=new Map,vA(o,i,s,r)),o===e&&(i??=[],i.push(o));return i!==null?(i.push(...e===null?n:n.slice(1)),[i,r,s]):null}function vA(n,e,t,i){let r=e.length;n.findHostDirectiveDefs(n,e,i),t.set(n,[r,e.length-1])}function yA(n,e,t){e.componentOffset=t,(n.components??=[]).push(e.index)}function _A(n,e,t,i,r,s,o){let a=i.length,c=!1;for(let d=0;d<a;d++){let h=i[d];!c&&Ii(h)&&(c=!0,yA(n,t,d)),Vp(hu(t,e),n,h.type)}wA(t,n.data.length,a);for(let d=0;d<a;d++){let h=i[d];h.providersResolver&&h.providersResolver(h)}let l=!1,u=!1,f=Hx(n,e,a,null);a>0&&(t.directiveToIndex=new Map);for(let d=0;d<a;d++){let h=i[d];if(t.mergedAttrs=Ba(t.mergedAttrs,h.hostAttrs),MA(n,t,e,f,h),EA(f,h,r),o!==null&&o.has(h)){let[x,m]=o.get(h);t.directiveToIndex.set(h.type,[f,x+t.directiveStart,m+t.directiveStart])}else(s===null||!s.has(h))&&t.directiveToIndex.set(h.type,f);h.contentQueries!==null&&(t.flags|=4),(h.hostBindings!==null||h.hostAttrs!==null||h.hostVars!==0)&&(t.flags|=64);let g=h.type.prototype;!l&&(g.ngOnChanges||g.ngOnInit||g.ngDoCheck)&&((n.preOrderHooks??=[]).push(t.index),l=!0),!u&&(g.ngOnChanges||g.ngDoCheck)&&((n.preOrderCheckHooks??=[]).push(t.index),u=!0),f++}xA(n,t,s)}function xA(n,e,t){for(let i=e.directiveStart;i<e.directiveEnd;i++){let r=n.data[i];if(t===null||!t.has(r))Q_(0,e,r,i),Q_(1,e,r,i),t0(e,i,!1);else{let s=t.get(r);e0(0,e,s,i),e0(1,e,s,i),t0(e,i,!0)}}}function Q_(n,e,t,i){let r=n===0?t.inputs:t.outputs;for(let s in r)if(r.hasOwnProperty(s)){let o;n===0?o=e.inputs??={}:o=e.outputs??={},o[s]??=[],o[s].push(i),lM(e,s)}}function e0(n,e,t,i){let r=n===0?t.inputs:t.outputs;for(let s in r)if(r.hasOwnProperty(s)){let o=r[s],a;n===0?a=e.hostDirectiveInputs??={}:a=e.hostDirectiveOutputs??={},a[o]??=[],a[o].push(i,s),lM(e,o)}}function lM(n,e){e==="class"?n.flags|=8:e==="style"&&(n.flags|=16)}function t0(n,e,t){let{attrs:i,inputs:r,hostDirectiveInputs:s}=n;if(i===null||!t&&r===null||t&&s===null||Xm(n)){n.initialInputs??=[],n.initialInputs.push(null);return}let o=null,a=0;for(;a<i.length;){let c=i[a];if(c===0){a+=4;continue}else if(c===5){a+=2;continue}else if(typeof c=="number")break;if(!t&&r.hasOwnProperty(c)){let l=r[c];for(let u of l)if(u===e){o??=[],o.push(c,i[a+1]);break}}else if(t&&s.hasOwnProperty(c)){let l=s[c];for(let u=0;u<l.length;u+=2)if(l[u]===e){o??=[],o.push(l[u+1],i[a+1]);break}}a+=2}n.initialInputs??=[],n.initialInputs.push(o)}function MA(n,e,t,i,r){n.data[i]=r;let s=r.factory||(r.factory=lo(r.type,!0)),o=new ys(s,Ii(r),ft);n.blueprint[i]=o,t[i]=o,bA(n,e,i,Hx(n,t,r.hostVars,Or),r)}function bA(n,e,t,i,r){let s=r.hostBindings;if(s){let o=n.hostBindingOpCodes;o===null&&(o=n.hostBindingOpCodes=[]);let a=~e.index;SA(o)!=a&&o.push(a),o.push(t,i,s)}}function SA(n){let e=n.length;for(;e>0;){let t=n[--e];if(typeof t=="number"&&t<0)return t}return 0}function EA(n,e,t){if(t){if(e.exportAs)for(let i=0;i<e.exportAs.length;i++)t[e.exportAs[i]]=n;Ii(e)&&(t[""]=n)}}function wA(n,e,t){n.flags|=1,n.directiveStart=e,n.directiveEnd=e+t,n.providerIndexes=e}function uM(n,e,t,i,r,s,o,a){let c=e.consts,l=uu(c,o),u=ag(e,n,2,i,l);return s&&cM(e,t,u,uu(c,a),r),u.mergedAttrs=Ba(u.mergedAttrs,u.attrs),u.attrs!==null&&K_(u,u.attrs,!1),u.mergedAttrs!==null&&K_(u,u.mergedAttrs,!0),e.queries!==null&&e.queries.elementStart(e,u),u}function dM(n,e){ix(n,e),F0(e)&&n.queries.elementEnd(e)}var _u=class extends ku{ngModule;constructor(e){super(),this.ngModule=e}resolveComponentFactory(e){let t=uo(e);return new Ga(t,this.ngModule)}};function CA(n){return Object.keys(n).map(e=>{let[t,i,r]=n[e],s={propName:t,templateName:e,isSignal:(i&Fu.SignalBased)!==0};return r&&(s.transform=r),s})}function TA(n){return Object.keys(n).map(e=>({propName:n[e],templateName:e}))}function DA(n,e,t){let i=e instanceof ei?e:e?.injector;return i&&n.getStandaloneInjector!==null&&(i=n.getStandaloneInjector(i)||i),i?new tm(t,i):t}function AA(n){let e=n.get(mo,null);if(e===null)throw new Ce(407,!1);let t=n.get(pA,null),i=n.get(Ha,null);return{rendererFactory:e,sanitizer:t,changeDetectionScheduler:i}}function IA(n,e){let t=(n.selectors[0][0]||"div").toLowerCase();return Ox(e,t,t==="svg"?PC:t==="math"?OC:null)}var Ga=class extends aM{componentDef;ngModule;selector;componentType;ngContentSelectors;isBoundToModule;cachedInputs=null;cachedOutputs=null;get inputs(){return this.cachedInputs??=CA(this.componentDef.inputs),this.cachedInputs}get outputs(){return this.cachedOutputs??=TA(this.componentDef.outputs),this.cachedOutputs}constructor(e,t){super(),this.componentDef=e,this.ngModule=t,this.componentType=e.type,this.selector=lD(e.selectors),this.ngContentSelectors=e.ngContentSelectors??[],this.isBoundToModule=!!t}create(e,t,i,r){Nt(22);let s=st(null);try{let o=this.componentDef,a=i?["ng-version","19.2.21"]:uD(this.componentDef.selectors[0]),c=Ym(0,null,null,1,0,null,null,null,null,[a],null),l=DA(o,r||this.ngModule,e),u=AA(l),f=u.rendererFactory.createRenderer(null,o),d=i?pD(f,i,o.encapsulation,l):IA(o,f),h=Zm(null,c,null,512|Vx(o),null,null,u,f,l,null,Rx(d,l,!0));h[tr]=d,Om(h);let g=null;try{let x=uM(tr,c,h,"#host",()=>[this.componentDef],!0,0);d&&(Lx(f,d,x),Ya(d,h)),Km(c,h,x),Px(c,x,h),dM(c,x),t!==void 0&&RA(x,this.ngContentSelectors,t),g=Ni(x.index,h),h[On]=g[On],eg(c,h,null)}catch(x){throw g!==null&&qp(g),qp(h),x}finally{Nt(23),Fm()}return new nm(this.componentType,h)}finally{st(s)}}},nm=class extends fA{_rootLView;instance;hostView;changeDetectorRef;componentType;location;previousInputValues=null;_tNode;constructor(e,t){super(),this._rootLView=t,this._tNode=H0(t[Qe],tr),this.location=Eo(this._tNode,t),this.instance=Ni(this._tNode.index,t)[On],this.hostView=this.changeDetectorRef=new za(t,void 0,!1),this.componentType=e}setInput(e,t){let i=this._tNode;if(this.previousInputValues??=new Map,this.previousInputValues.has(e)&&Object.is(this.previousInputValues.get(e),t))return;let r=this._rootLView,s=Qm(i,r[Qe],r,e,t);this.previousInputValues.set(e,t);let o=Ni(i.index,r);sg(o,1)}get injector(){return new fs(this._tNode,this._rootLView)}destroy(){this.hostView.destroy()}onDestroy(e){this.hostView.onDestroy(e)}};function RA(n,e,t){let i=n.projection=[];for(let r=0;r<e.length;r++){let s=t[r];i.push(s!=null&&s.length?Array.from(s):null)}}var Fr=(()=>{class n{static __NG_ELEMENT_ID__=NA}return n})();function NA(){let n=ti();return hM(n,wt())}var PA=Fr,fM=class extends PA{_lContainer;_hostTNode;_hostLView;constructor(e,t,i){super(),this._lContainer=e,this._hostTNode=t,this._hostLView=i}get element(){return Eo(this._hostTNode,this._hostLView)}get injector(){return new fs(this._hostTNode,this._hostLView)}get parentInjector(){let e=Bm(this._hostTNode,this._hostLView);if(sx(e)){let t=fu(e,this._hostLView),i=du(e),r=t[Qe].data[i+8];return new fs(r,t)}else return new fs(null,this._hostLView)}clear(){for(;this.length>0;)this.remove(this.length-1)}get(e){let t=n0(this._lContainer);return t!==null&&t[e]||null}get length(){return this._lContainer.length-Hn}createEmbeddedView(e,t,i){let r,s;typeof i=="number"?r=i:i!=null&&(r=i.index,s=i.injector);let o=J_(this._lContainer,e.ssrId),a=e.createEmbeddedViewImpl(t||{},s,o);return this.insertImpl(a,r,Y_(this._hostTNode,o)),a}createComponent(e,t,i,r,s){let o=e&&!AC(e),a;if(o)a=t;else{let g=t||{};a=g.index,i=g.injector,r=g.projectableNodes,s=g.environmentInjector||g.ngModuleRef}let c=o?e:new Ga(uo(e)),l=i||this.parentInjector;if(!s&&c.ngModule==null){let x=(o?l:this.parentInjector).get(ei,null);x&&(s=x)}let u=uo(c.componentType??{}),f=J_(this._lContainer,u?.id??null),d=f?.firstChild??null,h=c.create(l,r,d,s);return this.insertImpl(h.hostView,a,Y_(this._hostTNode,f)),h}insert(e,t){return this.insertImpl(e,t,!0)}insertImpl(e,t,i){let r=e._lView;if(LC(r)){let a=this.indexOf(e);if(a!==-1)this.detach(a);else{let c=r[vn],l=new fM(c,c[hi],c[vn]);l.detach(l.indexOf(e))}}let s=this._adjustIndex(t),o=this._lContainer;return iA(o,r,s,i),e.attachToViewContainerRef(),w0(bp(o),s,e),e}move(e,t){return this.insert(e,t)}indexOf(e){let t=n0(this._lContainer);return t!==null?t.indexOf(e):-1}remove(e){let t=this._adjustIndex(e,-1),i=Qp(this._lContainer,t);i&&(iu(bp(this._lContainer),t),Yx(i[Qe],i))}detach(e){let t=this._adjustIndex(e,-1),i=Qp(this._lContainer,t);return i&&iu(bp(this._lContainer),t)!=null?new za(i):null}_adjustIndex(e,t=0){return e??this.length+t}};function n0(n){return n[cu]}function bp(n){return n[cu]||(n[cu]=[])}function hM(n,e){let t,i=e[n.index];return or(i)?t=i:(t=sM(i,e,null,n),e[n.index]=t,Jm(e,t)),FA(t,e,n,i),new fM(t,n,e)}function OA(n,e){let t=n[Yt],i=t.createComment(""),r=Oi(e,n),s=t.parentNode(r);return vu(t,s,i,t.nextSibling(r),!1),i}var FA=UA,LA=()=>!1;function kA(n,e,t){return LA(n,e,t)}function UA(n,e,t,i){if(n[ms])return;let r;t.type&8?r=Ri(i):r=OA(e,t),n[ms]=r}var im=class n{queryList;matches=null;constructor(e){this.queryList=e}clone(){return new n(this.queryList)}setDirty(){this.queryList.setDirty()}},rm=class n{queries;constructor(e=[]){this.queries=e}createEmbeddedView(e){let t=e.queries;if(t!==null){let i=e.contentQueries!==null?e.contentQueries[0]:t.length,r=[];for(let s=0;s<i;s++){let o=t.getByIndex(s),a=this.queries[o.indexInDeclarationView];r.push(a.clone())}return new n(r)}return null}insertView(e){this.dirtyQueriesWithMatches(e)}detachView(e){this.dirtyQueriesWithMatches(e)}finishViewCreation(e){this.dirtyQueriesWithMatches(e)}dirtyQueriesWithMatches(e){for(let t=0;t<this.queries.length;t++)cg(e,t).matches!==null&&this.queries[t].setDirty()}},sm=class{flags;read;predicate;constructor(e,t,i=null){this.flags=t,this.read=i,typeof e=="string"?this.predicate=$A(e):this.predicate=e}},om=class n{queries;constructor(e=[]){this.queries=e}elementStart(e,t){for(let i=0;i<this.queries.length;i++)this.queries[i].elementStart(e,t)}elementEnd(e){for(let t=0;t<this.queries.length;t++)this.queries[t].elementEnd(e)}embeddedTView(e){let t=null;for(let i=0;i<this.length;i++){let r=t!==null?t.length:0,s=this.getByIndex(i).embeddedTView(e,r);s&&(s.indexInDeclarationView=i,t!==null?t.push(s):t=[s])}return t!==null?new n(t):null}template(e,t){for(let i=0;i<this.queries.length;i++)this.queries[i].template(e,t)}getByIndex(e){return this.queries[e]}get length(){return this.queries.length}track(e){this.queries.push(e)}},am=class n{metadata;matches=null;indexInDeclarationView=-1;crossesNgTemplate=!1;_declarationNodeIndex;_appliesToNextNode=!0;constructor(e,t=-1){this.metadata=e,this._declarationNodeIndex=t}elementStart(e,t){this.isApplyingToNode(t)&&this.matchTNode(e,t)}elementEnd(e){this._declarationNodeIndex===e.index&&(this._appliesToNextNode=!1)}template(e,t){this.elementStart(e,t)}embeddedTView(e,t){return this.isApplyingToNode(e)?(this.crossesNgTemplate=!0,this.addMatch(-e.index,t),new n(this.metadata)):null}isApplyingToNode(e){if(this._appliesToNextNode&&(this.metadata.flags&1)!==1){let t=this._declarationNodeIndex,i=e.parent;for(;i!==null&&i.type&8&&i.index!==t;)i=i.parent;return t===(i!==null?i.index:-1)}return this._appliesToNextNode}matchTNode(e,t){let i=this.metadata.predicate;if(Array.isArray(i))for(let r=0;r<i.length;r++){let s=i[r];this.matchTNodeWithReadOption(e,t,BA(t,s)),this.matchTNodeWithReadOption(e,t,Jl(t,e,s,!1,!1))}else i===_s?t.type&4&&this.matchTNodeWithReadOption(e,t,-1):this.matchTNodeWithReadOption(e,t,Jl(t,e,i,!1,!1))}matchTNodeWithReadOption(e,t,i){if(i!==null){let r=this.metadata.read;if(r!==null)if(r===Pr||r===Fr||r===_s&&t.type&4)this.addMatch(t.index,-2);else{let s=Jl(t,e,r,!1,!1);s!==null&&this.addMatch(t.index,s)}else this.addMatch(t.index,i)}}addMatch(e,t){this.matches===null?this.matches=[e,t]:this.matches.push(e,t)}};function BA(n,e){let t=n.localNames;if(t!==null){for(let i=0;i<t.length;i+=2)if(t[i]===e)return t[i+1]}return null}function VA(n,e){return n.type&11?Eo(n,e):n.type&4?og(n,e):null}function HA(n,e,t,i){return t===-1?VA(e,n):t===-2?zA(n,e,i):Va(n,n[Qe],t,e)}function zA(n,e,t){if(t===Pr)return Eo(e,n);if(t===_s)return og(e,n);if(t===Fr)return hM(e,n)}function pM(n,e,t,i){let r=e[er].queries[i];if(r.matches===null){let s=n.data,o=t.matches,a=[];for(let c=0;o!==null&&c<o.length;c+=2){let l=o[c];if(l<0)a.push(null);else{let u=s[l];a.push(HA(e,u,o[c+1],t.metadata.read))}}r.matches=a}return r.matches}function cm(n,e,t,i){let r=n.queries.getByIndex(t),s=r.matches;if(s!==null){let o=pM(n,e,r,t);for(let a=0;a<s.length;a+=2){let c=s[a];if(c>0)i.push(o[a/2]);else{let l=s[a+1],u=e[-c];for(let f=Hn;f<u.length;f++){let d=u[f];d[ps]===d[vn]&&cm(d[Qe],d,l,i)}if(u[po]!==null){let f=u[po];for(let d=0;d<f.length;d++){let h=f[d];cm(h[Qe],h,l,i)}}}}}return i}function GA(n,e){return n[er].queries[e].queryList}function jA(n,e,t){let i=new $p((t&4)===4);return BC(n,e,i,i.destroy),(e[er]??=new rm).queries.push(new im(i))-1}function WA(n,e,t){let i=yn();return i.firstCreatePass&&(qA(i,new sm(n,e,t),-1),(e&2)===2&&(i.staticViewQueries=!0)),jA(i,wt(),e)}function $A(n){return n.split(",").map(e=>e.trim())}function qA(n,e,t){n.queries===null&&(n.queries=new om),n.queries.track(new am(e,t))}function cg(n,e){return n.queries.getByIndex(e)}function XA(n,e){let t=n[Qe],i=cg(t,e);return i.crossesNgTemplate?cm(t,n,e,[]):pM(t,n,i,e)}var go=class{},lg=class{};var lm=class extends go{ngModuleType;_parent;_bootstrapComponents=[];_r3Injector;instance;destroyCbs=[];componentFactoryResolver=new _u(this);constructor(e,t,i,r=!0){super(),this.ngModuleType=e,this._parent=t;let s=D0(e);this._bootstrapComponents=Ux(s.bootstrap),this._r3Injector=px(e,t,[{provide:go,useValue:this},{provide:ku,useValue:this.componentFactoryResolver},...i],Pn(e),new Set(["environment"])),r&&this.resolveInjectorInitializers()}resolveInjectorInitializers(){this._r3Injector.resolveInjectorInitializers(),this.instance=this._r3Injector.get(this.ngModuleType)}get injector(){return this._r3Injector}destroy(){let e=this._r3Injector;!e.destroyed&&e.destroy(),this.destroyCbs.forEach(t=>t()),this.destroyCbs=null}onDestroy(e){this.destroyCbs.push(e)}},um=class extends lg{moduleType;constructor(e){super(),this.moduleType=e}create(e){return new lm(this.moduleType,e,[])}};var xu=class extends go{injector;componentFactoryResolver=new _u(this);instance=null;constructor(e){super();let t=new ka([...e.providers,{provide:go,useValue:this},{provide:ku,useValue:this.componentFactoryResolver}],e.parent||Dm(),e.debugName,new Set(["environment"]));this.injector=t,e.runEnvironmentInitializers&&t.resolveInjectorInitializers()}destroy(){this.injector.destroy()}onDestroy(e){this.injector.onDestroy(e)}};function Uu(n,e,t=null){return new xu({providers:n,parent:e,debugName:t,runEnvironmentInitializers:!0}).injector}var YA=(()=>{class n{_injector;cachedInjectors=new Map;constructor(t){this._injector=t}getOrCreateStandaloneInjector(t){if(!t.standalone)return null;if(!this.cachedInjectors.has(t)){let i=A0(!1,t.type),r=i.length>0?Uu([i],this._injector,`Standalone[${t.type.name}]`):null;this.cachedInjectors.set(t,r)}return this.cachedInjectors.get(t)}ngOnDestroy(){try{for(let t of this.cachedInjectors.values())t!==null&&t.destroy()}finally{this.cachedInjectors.clear()}}static \u0275prov=Ne({token:n,providedIn:"environment",factory:()=>new n(Ye(ei))})}return n})();function _n(n){return Wa(()=>{let e=mM(n),t=tt(le({},e),{decls:n.decls,vars:n.vars,template:n.template,consts:n.consts||null,ngContentSelectors:n.ngContentSelectors,onPush:n.changeDetection===Sx.OnPush,directiveDefs:null,pipeDefs:null,dependencies:e.standalone&&n.dependencies||null,getStandaloneInjector:e.standalone?r=>r.get(YA).getOrCreateStandaloneInjector(t):null,getExternalStyles:null,signals:n.signals??!1,data:n.data||{},encapsulation:n.encapsulation||Pi.Emulated,styles:n.styles||Nn,_:null,schemas:n.schemas||null,tView:null,id:""});e.standalone&&$m("NgStandalone"),gM(t);let i=n.dependencies;return t.directiveDefs=i0(i,!1),t.pipeDefs=i0(i,!0),t.id=eI(t),t})}function ZA(n){return uo(n)||gC(n)}function JA(n){return n!==null}function Ts(n){return Wa(()=>({type:n.type,bootstrap:n.bootstrap||Nn,declarations:n.declarations||Nn,imports:n.imports||Nn,exports:n.exports||Nn,transitiveCompileScopes:null,schemas:n.schemas||null,id:n.id||null}))}function KA(n,e){if(n==null)return hs;let t={};for(let i in n)if(n.hasOwnProperty(i)){let r=n[i],s,o,a,c;Array.isArray(r)?(a=r[0],s=r[1],o=r[2]??s,c=r[3]||null):(s=r,o=r,a=Fu.None,c=null),t[s]=[i,a,c],e[s]=o}return t}function QA(n){if(n==null)return hs;let e={};for(let t in n)n.hasOwnProperty(t)&&(e[n[t]]=t);return e}function xn(n){return Wa(()=>{let e=mM(n);return gM(e),e})}function mM(n){let e={};return{type:n.type,providersResolver:null,factory:null,hostBindings:n.hostBindings||null,hostVars:n.hostVars||0,hostAttrs:n.hostAttrs||null,contentQueries:n.contentQueries||null,declaredInputs:e,inputConfig:n.inputs||hs,exportAs:n.exportAs||null,standalone:n.standalone??!0,signals:n.signals===!0,selectors:n.selectors||Nn,viewQuery:n.viewQuery||null,features:n.features||null,setInput:null,findHostDirectiveDefs:null,hostDirectives:null,inputs:KA(n.inputs,e),outputs:QA(n.outputs),debugInfo:null}}function gM(n){n.features?.forEach(e=>e(n))}function i0(n,e){if(!n)return null;let t=e?vC:ZA;return()=>(typeof n=="function"?n():n).map(i=>t(i)).filter(JA)}function eI(n){let e=0,t=typeof n.consts=="function"?"":n.consts,i=[n.selectors,n.ngContentSelectors,n.hostVars,n.hostAttrs,t,n.vars,n.decls,n.encapsulation,n.standalone,n.signals,n.exportAs,JSON.stringify(n.inputs),JSON.stringify(n.outputs),Object.getOwnPropertyNames(n.type.prototype),!!n.contentQueries,!!n.viewQuery];for(let s of i.join("|"))e=Math.imul(31,e)+s.charCodeAt(0)<<0;return e+=2147483648,"c"+e}function tI(n){return Object.getPrototypeOf(n.prototype).constructor}function ar(n){let e=tI(n.type),t=!0,i=[n];for(;e;){let r;if(Ii(n))r=e.\u0275cmp||e.\u0275dir;else{if(e.\u0275cmp)throw new Ce(903,!1);r=e.\u0275dir}if(r){if(t){i.push(r);let o=n;o.inputs=Sp(n.inputs),o.declaredInputs=Sp(n.declaredInputs),o.outputs=Sp(n.outputs);let a=r.hostBindings;a&&oI(n,a);let c=r.viewQuery,l=r.contentQueries;if(c&&rI(n,c),l&&sI(n,l),nI(n,r),qw(n.outputs,r.outputs),Ii(r)&&r.data.animation){let u=n.data;u.animation=(u.animation||[]).concat(r.data.animation)}}let s=r.features;if(s)for(let o=0;o<s.length;o++){let a=s[o];a&&a.ngInherit&&a(n),a===ar&&(t=!1)}}e=Object.getPrototypeOf(e)}iI(i)}function nI(n,e){for(let t in e.inputs){if(!e.inputs.hasOwnProperty(t)||n.inputs.hasOwnProperty(t))continue;let i=e.inputs[t];i!==void 0&&(n.inputs[t]=i,n.declaredInputs[t]=e.declaredInputs[t])}}function iI(n){let e=0,t=null;for(let i=n.length-1;i>=0;i--){let r=n[i];r.hostVars=e+=r.hostVars,r.hostAttrs=Ba(r.hostAttrs,t=Ba(t,r.hostAttrs))}}function Sp(n){return n===hs?{}:n===Nn?[]:n}function rI(n,e){let t=n.viewQuery;t?n.viewQuery=(i,r)=>{e(i,r),t(i,r)}:n.viewQuery=e}function sI(n,e){let t=n.contentQueries;t?n.contentQueries=(i,r,s)=>{e(i,r,s),t(i,r,s)}:n.contentQueries=e}function oI(n,e){let t=n.hostBindings;t?n.hostBindings=(i,r)=>{e(i,r),t(i,r)}:n.hostBindings=e}function vM(n){return cI(n)?Array.isArray(n)||!(n instanceof Map)&&Symbol.iterator in n:!1}function aI(n,e){if(Array.isArray(n))for(let t=0;t<n.length;t++)e(n[t]);else{let t=n[Symbol.iterator](),i;for(;!(i=t.next()).done;)e(i.value)}}function cI(n){return n!==null&&(typeof n=="function"||typeof n=="object")}function Co(n,e,t){let i=n[e];return Object.is(i,t)?!1:(n[e]=t,!0)}function lI(n,e,t,i,r,s,o,a,c){let l=e.consts,u=ag(e,n,4,o||null,a||null);W0()&&cM(e,t,u,uu(l,c),$x),u.mergedAttrs=Ba(u.mergedAttrs,u.attrs),ix(e,u);let f=u.tView=Ym(2,u,i,r,s,e.directiveRegistry,e.pipeRegistry,null,e.schemas,l,null);return e.queries!==null&&(e.queries.template(e,u),f.queries=e.queries.embeddedTView(u)),u}function uI(n,e,t,i,r,s,o,a,c,l){let u=t+tr,f=e.firstCreatePass?lI(u,e,n,i,r,s,o,a,c):e.data[u];qa(f,!1);let d=dI(e,n,f,t);km()&&ig(e,n,d,f),Ya(d,n);let h=sM(d,n,d,f);return n[u]=h,Jm(n,h),kA(h,f,n),Am(f)&&Km(e,n,f),c!=null&&jx(n,f,l),f}function on(n,e,t,i,r,s,o,a){let c=wt(),l=yn(),u=uu(l.consts,s);return uI(c,l,n,e,t,i,r,u,o,a),on}var dI=fI;function fI(n,e,t,i){return Um(!0),e[Yt].createComment("")}var yM=(()=>{class n{log(t){console.log(t)}warn(t){console.warn(t)}static \u0275fac=function(i){return new(i||n)};static \u0275prov=Ne({token:n,factory:n.\u0275fac,providedIn:"platform"})}return n})();var _M=new Re("");var hI=(()=>{class n{static \u0275prov=Ne({token:n,providedIn:"root",factory:()=>new dm})}return n})(),dm=class{queuedEffectCount=0;queues=new Map;schedule(e){this.enqueue(e)}remove(e){let t=e.zone,i=this.queues.get(t);i.has(e)&&(i.delete(e),this.queuedEffectCount--)}enqueue(e){let t=e.zone;this.queues.has(t)||this.queues.set(t,new Set);let i=this.queues.get(t);i.has(e)||(this.queuedEffectCount++,i.add(e))}flush(){for(;this.queuedEffectCount>0;)for(let[e,t]of this.queues)e===null?this.flushQueue(t):e.run(()=>this.flushQueue(t))}flushQueue(e){for(let t of e)e.delete(t),this.queuedEffectCount--,t.run()}};function Ds(n){return!!n&&typeof n.then=="function"}function xM(n){return!!n&&typeof n.subscribe=="function"}var pI=new Re("");var MM=(()=>{class n{resolve;reject;initialized=!1;done=!1;donePromise=new Promise((t,i)=>{this.resolve=t,this.reject=i});appInits=ge(pI,{optional:!0})??[];injector=ge(nr);constructor(){}runInitializers(){if(this.initialized)return;let t=[];for(let r of this.appInits){let s=fi(this.injector,r);if(Ds(s))t.push(s);else if(xM(s)){let o=new Promise((a,c)=>{s.subscribe({complete:a,error:c})});t.push(o)}}let i=()=>{this.done=!0,this.resolve()};Promise.all(t).then(()=>{i()}).catch(r=>{this.reject(r)}),t.length===0&&i(),this.initialized=!0}static \u0275fac=function(i){return new(i||n)};static \u0275prov=Ne({token:n,factory:n.\u0275fac,providedIn:"root"})}return n})(),ug=new Re("");function mI(){Xh(()=>{throw new Ce(600,!1)})}function gI(n){return n.isBoundToModule}var vI=10;var xs=(()=>{class n{_runningTick=!1;_destroyed=!1;_destroyListeners=[];_views=[];internalErrorHandler=ge(wT);afterRenderManager=ge(VT);zonelessEnabled=ge(Vm);rootEffectScheduler=ge(hI);dirtyFlags=0;tracingSnapshot=null;externalTestViews=new Set;afterTick=new qt;get allViews(){return[...this.externalTestViews.keys(),...this._views]}get destroyed(){return this._destroyed}componentTypes=[];components=[];isStable=ge(So).hasPendingTasks.pipe(lt(t=>!t));constructor(){ge(Pu,{optional:!0})}whenStable(){let t;return new Promise(i=>{t=this.isStable.subscribe({next:r=>{r&&i()}})}).finally(()=>{t.unsubscribe()})}_injector=ge(ei);_rendererFactory=null;get injector(){return this._injector}bootstrap(t,i){return this.bootstrapImpl(t,i)}bootstrapImpl(t,i,r=nr.NULL){Nt(10);let s=t instanceof aM;if(!this._injector.get(MM).done){let h="";throw new Ce(405,h)}let a;s?a=t:a=this._injector.get(ku).resolveComponentFactory(t),this.componentTypes.push(a.componentType);let c=gI(a)?void 0:this._injector.get(go),l=i||a.selector,u=a.create(r,[],l,c),f=u.location.nativeElement,d=u.injector.get(_M,null);return d?.registerApplication(f),u.onDestroy(()=>{this.detachView(u.hostView),Kl(this.components,u),d?.unregisterApplication(f)}),this._loadComponent(u),Nt(11,u),u}tick(){this.zonelessEnabled||(this.dirtyFlags|=1),this._tick()}_tick(){Nt(12),this.tracingSnapshot!==null?this.tracingSnapshot.run(Ix.CHANGE_DETECTION,this.tickImpl):this.tickImpl()}tickImpl=()=>{if(this._runningTick)throw new Ce(101,!1);let t=st(null);try{this._runningTick=!0,this.synchronize()}catch(i){this.internalErrorHandler(i)}finally{this._runningTick=!1,this.tracingSnapshot?.dispose(),this.tracingSnapshot=null,st(t),this.afterTick.next(),Nt(13)}};synchronize(){this._rendererFactory===null&&!this._injector.destroyed&&(this._rendererFactory=this._injector.get(mo,null,{optional:!0}));let t=0;for(;this.dirtyFlags!==0&&t++<vI;)Nt(14),this.synchronizeOnce(),Nt(15)}synchronizeOnce(){if(this.dirtyFlags&16&&(this.dirtyFlags&=-17,this.rootEffectScheduler.flush()),this.dirtyFlags&7){let t=!!(this.dirtyFlags&1);this.dirtyFlags&=-8,this.dirtyFlags|=8;for(let{_lView:i,notifyErrorHandler:r}of this.allViews)yI(i,r,t,this.zonelessEnabled);if(this.dirtyFlags&=-5,this.syncDirtyFlagsWithViews(),this.dirtyFlags&23)return}else this._rendererFactory?.begin?.(),this._rendererFactory?.end?.();this.dirtyFlags&8&&(this.dirtyFlags&=-9,this.afterRenderManager.execute()),this.syncDirtyFlagsWithViews()}syncDirtyFlagsWithViews(){if(this.allViews.some(({_lView:t})=>Au(t))){this.dirtyFlags|=2;return}else this.dirtyFlags&=-8}attachView(t){let i=t;this._views.push(i),i.attachToAppRef(this)}detachView(t){let i=t;Kl(this._views,i),i.detachFromAppRef()}_loadComponent(t){this.attachView(t.hostView),this.tick(),this.components.push(t),this._injector.get(ug,[]).forEach(r=>r(t))}ngOnDestroy(){if(!this._destroyed)try{this._destroyListeners.forEach(t=>t()),this._views.slice().forEach(t=>t.destroy())}finally{this._destroyed=!0,this._views=[],this._destroyListeners=[]}}onDestroy(t){return this._destroyListeners.push(t),()=>Kl(this._destroyListeners,t)}destroy(){if(this._destroyed)throw new Ce(406,!1);let t=this._injector;t.destroy&&!t.destroyed&&t.destroy()}get viewCount(){return this._views.length}static \u0275fac=function(i){return new(i||n)};static \u0275prov=Ne({token:n,factory:n.\u0275fac,providedIn:"root"})}return n})();function Kl(n,e){let t=n.indexOf(e);t>-1&&n.splice(t,1)}function yI(n,e,t,i){if(!t&&!Au(n))return;tM(n,e,t&&!i?0:1)}function dg(n,e,t,i){let r=wt(),s=Ru();if(Co(r,s,e)){let o=yn(),a=Lm();bD(a,r,n,e,t,i)}return dg}function _I(n,e,t,i){return Co(n,Ru(),t)?e+wu(t)+i:Or}function ql(n,e){return n<<17|e<<2}function Ms(n){return n>>17&32767}function xI(n){return(n&2)==2}function MI(n,e){return n&131071|e<<17}function fm(n){return n|2}function vo(n){return(n&131068)>>2}function Ep(n,e){return n&-131069|e<<2}function bI(n){return(n&1)===1}function hm(n){return n|1}function SI(n,e,t,i,r,s){let o=s?e.classBindings:e.styleBindings,a=Ms(o),c=vo(o);n[i]=t;let l=!1,u;if(Array.isArray(t)){let f=t;u=f[1],(u===null||$a(f,u)>0)&&(l=!0)}else u=t;if(r)if(c!==0){let d=Ms(n[a+1]);n[i+1]=ql(d,a),d!==0&&(n[d+1]=Ep(n[d+1],i)),n[a+1]=MI(n[a+1],i)}else n[i+1]=ql(a,0),a!==0&&(n[a+1]=Ep(n[a+1],i)),a=i;else n[i+1]=ql(c,0),a===0?a=i:n[c+1]=Ep(n[c+1],i),c=i;l&&(n[i+1]=fm(n[i+1])),r0(n,u,i,!0),r0(n,u,i,!1),EI(e,u,n,i,s),o=ql(a,c),s?e.classBindings=o:e.styleBindings=o}function EI(n,e,t,i,r){let s=r?n.residualClasses:n.residualStyles;s!=null&&typeof e=="string"&&$a(s,e)>=0&&(t[i+1]=hm(t[i+1]))}function r0(n,e,t,i){let r=n[t+1],s=e===null,o=i?Ms(r):vo(r),a=!1;for(;o!==0&&(a===!1||s);){let c=n[o],l=n[o+1];wI(c,e)&&(a=!0,n[o+1]=i?hm(l):fm(l)),o=i?Ms(l):vo(l)}a&&(n[t+1]=i?fm(r):hm(r))}function wI(n,e){return n===null||e==null||(Array.isArray(n)?n[1]:n)===e?!0:Array.isArray(n)&&typeof e=="string"?$a(n,e)>=0:!1}var ui={textEnd:0,key:0,keyEnd:0,value:0,valueEnd:0};function CI(n){return n.substring(ui.key,ui.keyEnd)}function TI(n){return DI(n),bM(n,SM(n,0,ui.textEnd))}function bM(n,e){let t=ui.textEnd;return t===e?-1:(e=ui.keyEnd=AI(n,ui.key=e,t),SM(n,e,t))}function DI(n){ui.key=0,ui.keyEnd=0,ui.value=0,ui.valueEnd=0,ui.textEnd=n.length}function SM(n,e,t){for(;e<t&&n.charCodeAt(e)<=32;)e++;return e}function AI(n,e,t){for(;e<t&&n.charCodeAt(e)>32;)e++;return e}function At(n,e,t){let i=wt(),r=Ru();if(Co(i,r,e)){let s=yn(),o=Lm();Wx(s,o,i,n,e,i[Yt],t,!1)}return At}function pm(n,e,t,i,r){Qm(e,n,t,r?"class":"style",i)}function To(n,e,t){return EM(n,e,t,!1),To}function Fn(n,e){return EM(n,e,null,!0),Fn}function cr(n){RI(kI,II,n,!0)}function II(n,e){for(let t=TI(e);t>=0;t=bM(e,t))wm(n,CI(e),!0)}function EM(n,e,t,i){let r=wt(),s=yn(),o=Y0(2);if(s.firstUpdatePass&&CM(s,n,o,i),e!==Or&&Co(r,o,e)){let a=s.data[Es()];TM(s,a,r,r[Yt],n,r[o+1]=BI(e,t),i,o)}}function RI(n,e,t,i){let r=yn(),s=Y0(2);r.firstUpdatePass&&CM(r,null,s,i);let o=wt();if(t!==Or&&Co(o,s,t)){let a=r.data[Es()];if(DM(a,i)&&!wM(r,s)){let c=i?a.classesWithoutHost:a.stylesWithoutHost;c!==null&&(t=Dp(c,t||"")),pm(r,a,o,t,i)}else UI(r,a,o,o[Yt],o[s+1],o[s+1]=LI(n,e,t),i,s)}}function wM(n,e){return e>=n.expandoStartIndex}function CM(n,e,t,i){let r=n.data;if(r[t+1]===null){let s=r[Es()],o=wM(n,t);DM(s,i)&&e===null&&!o&&(e=!1),e=NI(r,s,e,i),SI(r,s,e,t,o,i)}}function NI(n,e,t,i){let r=KC(n),s=i?e.residualClasses:e.residualStyles;if(r===null)(i?e.classBindings:e.styleBindings)===0&&(t=wp(null,n,e,t,i),t=ja(t,e.attrs,i),s=null);else{let o=e.directiveStylingLast;if(o===-1||n[o]!==r)if(t=wp(r,n,e,t,i),s===null){let c=PI(n,e,i);c!==void 0&&Array.isArray(c)&&(c=wp(null,n,e,c[1],i),c=ja(c,e.attrs,i),OI(n,e,i,c))}else s=FI(n,e,i)}return s!==void 0&&(i?e.residualClasses=s:e.residualStyles=s),t}function PI(n,e,t){let i=t?e.classBindings:e.styleBindings;if(vo(i)!==0)return n[Ms(i)]}function OI(n,e,t,i){let r=t?e.classBindings:e.styleBindings;n[Ms(r)]=i}function FI(n,e,t){let i,r=e.directiveEnd;for(let s=1+e.directiveStylingLast;s<r;s++){let o=n[s].hostAttrs;i=ja(i,o,t)}return ja(i,e.attrs,t)}function wp(n,e,t,i,r){let s=null,o=t.directiveEnd,a=t.directiveStylingLast;for(a===-1?a=t.directiveStart:a++;a<o&&(s=e[a],i=ja(i,s.hostAttrs,r),s!==n);)a++;return n!==null&&(t.directiveStylingLast=a),i}function ja(n,e,t){let i=t?1:2,r=-1;if(e!==null)for(let s=0;s<e.length;s++){let o=e[s];typeof o=="number"?r=o:r===i&&(Array.isArray(n)||(n=n===void 0?[]:["",n]),wm(n,o,t?!0:e[++s]))}return n===void 0?null:n}function LI(n,e,t){if(t==null||t==="")return Nn;let i=[],r=qm(t);if(Array.isArray(r))for(let s=0;s<r.length;s++)n(i,r[s],!0);else if(typeof r=="object")for(let s in r)r.hasOwnProperty(s)&&n(i,s,r[s]);else typeof r=="string"&&e(i,r);return i}function kI(n,e,t){let i=String(e);i!==""&&!i.includes(" ")&&wm(n,i,t)}function UI(n,e,t,i,r,s,o,a){r===Or&&(r=Nn);let c=0,l=0,u=0<r.length?r[0]:null,f=0<s.length?s[0]:null;for(;u!==null||f!==null;){let d=c<r.length?r[c+1]:void 0,h=l<s.length?s[l+1]:void 0,g=null,x;u===f?(c+=2,l+=2,d!==h&&(g=f,x=h)):f===null||u!==null&&u<f?(c+=2,g=u):(l+=2,g=f,x=h),g!==null&&TM(n,e,t,i,g,x,o,a),u=c<r.length?r[c]:null,f=l<s.length?s[l]:null}}function TM(n,e,t,i,r,s,o,a){if(!(e.type&3))return;let c=n.data,l=c[a+1],u=bI(l)?s0(c,e,t,r,vo(l),o):void 0;if(!Mu(u)){Mu(s)||xI(l)&&(s=s0(c,null,t,r,a,o));let f=V0(Es(),t);GD(i,o,f,r,s)}}function s0(n,e,t,i,r,s){let o=e===null,a;for(;r>0;){let c=n[r],l=Array.isArray(c),u=l?c[1]:c,f=u===null,d=t[r+1];d===Or&&(d=f?Nn:void 0);let h=f?pp(d,i):u===i?d:void 0;if(l&&!Mu(h)&&(h=pp(c,i)),Mu(h)&&(a=h,o))return a;let g=n[r+1];r=o?Ms(g):vo(g)}if(e!==null){let c=s?e.residualClasses:e.residualStyles;c!=null&&(a=pp(c,i))}return a}function Mu(n){return n!==void 0}function BI(n,e){return n==null||n===""||(typeof e=="string"?n=n+e:typeof n=="object"&&(n=Pn(qm(n)))),n}function DM(n,e){return(n.flags&(e?8:16))!==0}function q(n,e,t,i){let r=wt(),s=yn(),o=tr+n,a=r[Yt],c=s.firstCreatePass?uM(o,s,r,e,$x,W0(),t,i):s.data[o],l=VI(s,r,c,a,e,n);r[o]=l;let u=Am(c);return qa(c,!0),Lx(a,l,c),!qx(c)&&km()&&ig(s,r,l,c),(VC()===0||u)&&Ya(l,r),HC(),u&&(Km(s,r,c),Px(s,c,r)),i!==null&&jx(r,c),q}function Y(){let n=ti();q0()?qC():(n=n.parent,qa(n,!1));let e=n;jC(e)&&WC(),zC();let t=yn();return t.firstCreatePass&&dM(t,e),e.classesWithoutHost!=null&&rT(e)&&pm(t,e,wt(),e.classesWithoutHost,!0),e.stylesWithoutHost!=null&&sT(e)&&pm(t,e,wt(),e.stylesWithoutHost,!1),Y}function Ie(n,e,t,i){return q(n,e,t,i),Y(),Ie}var VI=(n,e,t,i,r,s)=>(Um(!0),Ox(i,r,tT()));function Fi(){return wt()}var bu="en-US";var HI=bu;function zI(n){typeof n=="string"&&(HI=n.toLowerCase().replace(/_/g,"-"))}function o0(n,e,t){return function i(r){if(r===Function)return t;let s=_o(n)?Ni(n.index,e):e;sg(s,5);let o=e[On],a=a0(e,o,t,r),c=i.__ngNextListenerFn__;for(;c;)a=a0(e,o,c,r)&&a,c=c.__ngNextListenerFn__;return a}}function a0(n,e,t,i){let r=st(null);try{return Nt(6,e,t),t(i)!==!1}catch(s){return GI(n,s),!1}finally{Nt(7,e,t),st(r)}}function GI(n,e){let t=n[ho],i=t?t.get(ir,null):null;i&&i.handleError(e)}function c0(n,e,t,i,r,s){let o=e[t],a=e[Qe],l=a.data[t].outputs[i],u=o[l],f=a.firstCreatePass?Nm(a):null,d=Rm(e),h=u.subscribe(s),g=d.length;d.push(s,h),f&&f.push(r,n.index,g,-(g+1))}function ht(n,e,t,i){let r=wt(),s=yn(),o=ti();return AM(s,r,r[Yt],o,n,e,i),ht}function jI(n,e,t,i){let r=n.cleanup;if(r!=null)for(let s=0;s<r.length-1;s+=2){let o=r[s];if(o===t&&r[s+1]===i){let a=e[ou],c=r[s+2];return a.length>c?a[c]:null}typeof o=="string"&&(s+=2)}return null}function AM(n,e,t,i,r,s,o){let a=Am(i),l=n.firstCreatePass?Nm(n):null,u=Rm(e),f=!0;if(i.type&3||o){let d=Oi(i,e),h=o?o(d):d,g=u.length,x=o?p=>o(Ri(p[i.index])):i.index,m=null;if(!o&&a&&(m=jI(n,e,r,i.index)),m!==null){let p=m.__ngLastListenerFn__||m;p.__ngNextListenerFn__=s,m.__ngLastListenerFn__=s,f=!1}else{s=o0(i,e,s),zT(e,h,r,s);let p=t.listen(h,r,s);u.push(s,p),l&&l.push(r,x,g,g+1)}}else s=o0(i,e,s);if(f){let d=i.outputs?.[r],h=i.hostDirectiveOutputs?.[r];if(h&&h.length)for(let g=0;g<h.length;g+=2){let x=h[g],m=h[g+1];c0(i,e,x,m,r,s)}if(d&&d.length)for(let g of d)c0(i,e,g,r,r,s)}}function lr(n=1){return eT(n)}function IM(n,e,t){WA(n,e,t)}function RM(n){let e=wt(),t=yn(),i=Z0();Pm(i+1);let r=cg(t,i);if(n.dirty&&FC(e)===((r.metadata.flags&2)===2)){if(r.matches===null)n.reset([]);else{let s=XA(e,i);n.reset(s,DT),n.notifyOnChanges()}return!0}return!1}function NM(){return GA(wt(),Z0())}function de(n,e=""){let t=wt(),i=yn(),r=n+tr,s=i.firstCreatePass?ag(i,r,1,e,null):i.data[r],o=WI(i,t,s,e,n);t[r]=o,km()&&ig(i,t,o,s),qa(s,!1)}var WI=(n,e,t,i,r)=>(Um(!0),XT(e[Yt],i));function gi(n){return Do("",n,""),gi}function Do(n,e,t){let i=wt(),r=_I(i,n,e,t);return r!==Or&&$I(i,Es(),r),Do}function $I(n,e,t){let i=V0(e,n);YT(n[Yt],i,t)}function Za(n,e,t){Mx(e)&&(e=e());let i=wt(),r=Ru();if(Co(i,r,e)){let s=yn(),o=Lm();Wx(s,o,i,n,e,i[Yt],t,!1)}return Za}function Bu(n,e){let t=Mx(n);return t&&n.set(e),t}function Ja(n,e){let t=wt(),i=yn(),r=ti();return AM(i,t,t[Yt],r,n,e),Ja}function qI(n,e,t){let i=yn();if(i.firstCreatePass){let r=Ii(n);mm(t,i.data,i.blueprint,r,!0),mm(e,i.data,i.blueprint,r,!1)}}function mm(n,e,t,i,r){if(n=An(n),Array.isArray(n))for(let s=0;s<n.length;s++)mm(n[s],e,t,i,r);else{let s=yn(),o=wt(),a=ti(),c=fo(n)?n:An(n.provide),l=N0(n),u=a.providerIndexes&1048575,f=a.directiveStart,d=a.providerIndexes>>20;if(fo(n)||!n.multi){let h=new ys(l,r,ft),g=Tp(c,e,r?u:u+d,f);g===-1?(Vp(hu(a,o),s,c),Cp(s,n,e.length),e.push(c),a.directiveStart++,a.directiveEnd++,r&&(a.providerIndexes+=1048576),t.push(h),o.push(h)):(t[g]=h,o[g]=h)}else{let h=Tp(c,e,u+d,f),g=Tp(c,e,u,u+d),x=h>=0&&t[h],m=g>=0&&t[g];if(r&&!m||!r&&!x){Vp(hu(a,o),s,c);let p=ZI(r?YI:XI,t.length,r,i,l);!r&&m&&(t[g].providerFactory=p),Cp(s,n,e.length,0),e.push(c),a.directiveStart++,a.directiveEnd++,r&&(a.providerIndexes+=1048576),t.push(p),o.push(p)}else{let p=PM(t[r?g:h],l,!r&&i);Cp(s,n,h>-1?h:g,p)}!r&&i&&m&&t[g].componentProviders++}}}function Cp(n,e,t,i){let r=fo(e),s=bC(e);if(r||s){let c=(s?An(e.useClass):e).prototype.ngOnDestroy;if(c){let l=n.destroyHooks||(n.destroyHooks=[]);if(!r&&e.multi){let u=l.indexOf(t);u===-1?l.push(t,[i,c]):l[u+1].push(i,c)}else l.push(t,c)}}}function PM(n,e,t){return t&&n.componentProviders++,n.multi.push(e)-1}function Tp(n,e,t,i){for(let r=t;r<i;r++)if(e[r]===n)return r;return-1}function XI(n,e,t,i,r){return gm(this.multi,[])}function YI(n,e,t,i,r){let s=this.multi,o;if(this.providerFactory){let a=this.providerFactory.componentProviders,c=Va(i,i[Qe],this.providerFactory.index,r);o=c.slice(0,a),gm(s,o);for(let l=a;l<c.length;l++)o.push(c[l])}else o=[],gm(s,o);return o}function gm(n,e){for(let t=0;t<n.length;t++){let i=n[t];e.push(i())}return e}function ZI(n,e,t,i,r){let s=new ys(n,t,ft);return s.multi=[],s.index=e,s.componentProviders=0,PM(s,r,i&&!t),s}function Ka(n,e=[]){return t=>{t.providersResolver=(i,r)=>qI(i,r?r(n):n,e)}}var vm=class{ngModuleFactory;componentFactories;constructor(e,t){this.ngModuleFactory=e,this.componentFactories=t}},OM=(()=>{class n{compileModuleSync(t){return new um(t)}compileModuleAsync(t){return Promise.resolve(this.compileModuleSync(t))}compileModuleAndAllComponentsSync(t){let i=this.compileModuleSync(t),r=D0(t),s=Ux(r.declarations).reduce((o,a)=>{let c=uo(a);return c&&o.push(new Ga(c)),o},[]);return new vm(i,s)}compileModuleAndAllComponentsAsync(t){return Promise.resolve(this.compileModuleAndAllComponentsSync(t))}clearCache(){}clearCacheFor(t){}getModuleId(t){}static \u0275fac=function(i){return new(i||n)};static \u0275prov=Ne({token:n,factory:n.\u0275fac,providedIn:"root"})}return n})();var JI=(()=>{class n{zone=ge(sn);changeDetectionScheduler=ge(Ha);applicationRef=ge(xs);_onMicrotaskEmptySubscription;initialize(){this._onMicrotaskEmptySubscription||(this._onMicrotaskEmptySubscription=this.zone.onMicrotaskEmpty.subscribe({next:()=>{this.changeDetectionScheduler.runningTick||this.zone.run(()=>{this.applicationRef.tick()})}}))}ngOnDestroy(){this._onMicrotaskEmptySubscription?.unsubscribe()}static \u0275fac=function(i){return new(i||n)};static \u0275prov=Ne({token:n,factory:n.\u0275fac,providedIn:"root"})}return n})(),KI=new Re("",{factory:()=>!1});function FM({ngZoneFactory:n,ignoreChangesOutsideZone:e,scheduleInRootZone:t}){return n??=()=>new sn(tt(le({},kM()),{scheduleInRootZone:t})),[{provide:sn,useFactory:n},{provide:La,multi:!0,useFactory:()=>{let i=ge(JI,{optional:!0});return()=>i.initialize()}},{provide:La,multi:!0,useFactory:()=>{let i=ge(QI);return()=>{i.initialize()}}},e===!0?{provide:gx,useValue:!0}:[],{provide:vx,useValue:t??mx}]}function LM(n){let e=n?.ignoreChangesOutsideZone,t=n?.scheduleInRootZone,i=FM({ngZoneFactory:()=>{let r=kM(n);return r.scheduleInRootZone=t,r.shouldCoalesceEventChangeDetection&&$m("NgZone_CoalesceEvent"),new sn(r)},ignoreChangesOutsideZone:e,scheduleInRootZone:t});return Cm([{provide:KI,useValue:!0},{provide:Vm,useValue:!1},i])}function kM(n){return{enableLongStackTrace:!1,shouldCoalesceEventChangeDetection:n?.eventCoalescing??!1,shouldCoalesceRunChangeDetection:n?.runCoalescing??!1}}var QI=(()=>{class n{subscription=new $t;initialized=!1;zone=ge(sn);pendingTasks=ge(So);initialize(){if(this.initialized)return;this.initialized=!0;let t=null;!this.zone.isStable&&!this.zone.hasPendingMacrotasks&&!this.zone.hasPendingMicrotasks&&(t=this.pendingTasks.add()),this.zone.runOutsideAngular(()=>{this.subscription.add(this.zone.onStable.subscribe(()=>{sn.assertNotInAngularZone(),queueMicrotask(()=>{t!==null&&!this.zone.hasPendingMacrotasks&&!this.zone.hasPendingMicrotasks&&(this.pendingTasks.remove(t),t=null)})}))}),this.subscription.add(this.zone.onUnstable.subscribe(()=>{sn.assertInAngularZone(),t??=this.pendingTasks.add()}))}ngOnDestroy(){this.subscription.unsubscribe()}static \u0275fac=function(i){return new(i||n)};static \u0275prov=Ne({token:n,factory:n.\u0275fac,providedIn:"root"})}return n})();var e1=(()=>{class n{appRef=ge(xs);taskService=ge(So);ngZone=ge(sn);zonelessEnabled=ge(Vm);tracing=ge(Pu,{optional:!0});disableScheduling=ge(gx,{optional:!0})??!1;zoneIsDefined=typeof Zone<"u"&&!!Zone.root.run;schedulerTickApplyArgs=[{data:{__scheduler_tick__:!0}}];subscriptions=new $t;angularZoneId=this.zoneIsDefined?this.ngZone._inner?.get(mu):null;scheduleInRootZone=!this.zonelessEnabled&&this.zoneIsDefined&&(ge(vx,{optional:!0})??!1);cancelScheduledCallback=null;useMicrotaskScheduler=!1;runningTick=!1;pendingRenderTaskId=null;constructor(){this.subscriptions.add(this.appRef.afterTick.subscribe(()=>{this.runningTick||this.cleanup()})),this.subscriptions.add(this.ngZone.onUnstable.subscribe(()=>{this.runningTick||this.cleanup()})),this.disableScheduling||=!this.zonelessEnabled&&(this.ngZone instanceof Wp||!this.zoneIsDefined)}notify(t){if(!this.zonelessEnabled&&t===5)return;let i=!1;switch(t){case 0:{this.appRef.dirtyFlags|=2;break}case 3:case 2:case 4:case 5:case 1:{this.appRef.dirtyFlags|=4;break}case 6:{this.appRef.dirtyFlags|=2,i=!0;break}case 12:{this.appRef.dirtyFlags|=16,i=!0;break}case 13:{this.appRef.dirtyFlags|=2,i=!0;break}case 11:{i=!0;break}case 9:case 8:case 7:case 10:default:this.appRef.dirtyFlags|=8}if(this.appRef.tracingSnapshot=this.tracing?.snapshot(this.appRef.tracingSnapshot)??null,!this.shouldScheduleTick(i))return;let r=this.useMicrotaskScheduler?H_:yx;this.pendingRenderTaskId=this.taskService.add(),this.scheduleInRootZone?this.cancelScheduledCallback=Zone.root.run(()=>r(()=>this.tick())):this.cancelScheduledCallback=this.ngZone.runOutsideAngular(()=>r(()=>this.tick()))}shouldScheduleTick(t){return!(this.disableScheduling&&!t||this.appRef.destroyed||this.pendingRenderTaskId!==null||this.runningTick||this.appRef._runningTick||!this.zonelessEnabled&&this.zoneIsDefined&&Zone.current.get(mu+this.angularZoneId))}tick(){if(this.runningTick||this.appRef.destroyed)return;if(this.appRef.dirtyFlags===0){this.cleanup();return}!this.zonelessEnabled&&this.appRef.dirtyFlags&7&&(this.appRef.dirtyFlags|=1);let t=this.taskService.add();try{this.ngZone.run(()=>{this.runningTick=!0,this.appRef._tick()},void 0,this.schedulerTickApplyArgs)}catch(i){throw this.taskService.remove(t),i}finally{this.cleanup()}this.useMicrotaskScheduler=!0,H_(()=>{this.useMicrotaskScheduler=!1,this.taskService.remove(t)})}ngOnDestroy(){this.subscriptions.unsubscribe(),this.cleanup()}cleanup(){if(this.runningTick=!1,this.cancelScheduledCallback?.(),this.cancelScheduledCallback=null,this.pendingRenderTaskId!==null){let t=this.pendingRenderTaskId;this.pendingRenderTaskId=null,this.taskService.remove(t)}}static \u0275fac=function(i){return new(i||n)};static \u0275prov=Ne({token:n,factory:n.\u0275fac,providedIn:"root"})}return n})();function t1(){return typeof $localize<"u"&&$localize.locale||bu}var fg=new Re("",{providedIn:"root",factory:()=>ge(fg,Xe.Optional|Xe.SkipSelf)||t1()});var ym=new Re(""),n1=new Re("");function Na(n){return!n.moduleRef}function i1(n){let e=Na(n)?n.r3Injector:n.moduleRef.injector,t=e.get(sn);return t.run(()=>{Na(n)?n.r3Injector.resolveInjectorInitializers():n.moduleRef.resolveInjectorInitializers();let i=e.get(ir,null),r;if(t.runOutsideAngular(()=>{r=t.onError.subscribe({next:s=>{i.handleError(s)}})}),Na(n)){let s=()=>e.destroy(),o=n.platformInjector.get(ym);o.add(s),e.onDestroy(()=>{r.unsubscribe(),o.delete(s)})}else{let s=()=>n.moduleRef.destroy(),o=n.platformInjector.get(ym);o.add(s),n.moduleRef.onDestroy(()=>{Kl(n.allPlatformModules,n.moduleRef),r.unsubscribe(),o.delete(s)})}return s1(i,t,()=>{let s=e.get(MM);return s.runInitializers(),s.donePromise.then(()=>{let o=e.get(fg,bu);if(zI(o||bu),!e.get(n1,!0))return Na(n)?e.get(xs):(n.allPlatformModules.push(n.moduleRef),n.moduleRef);if(Na(n)){let c=e.get(xs);return n.rootComponent!==void 0&&c.bootstrap(n.rootComponent),c}else return r1(n.moduleRef,n.allPlatformModules),n.moduleRef})})})}function r1(n,e){let t=n.injector.get(xs);if(n._bootstrapComponents.length>0)n._bootstrapComponents.forEach(i=>t.bootstrap(i));else if(n.instance.ngDoBootstrap)n.instance.ngDoBootstrap(t);else throw new Ce(-403,!1);e.push(n)}function s1(n,e,t){try{let i=t();return Ds(i)?i.catch(r=>{throw e.runOutsideAngular(()=>n.handleError(r)),r}):i}catch(i){throw e.runOutsideAngular(()=>n.handleError(i)),i}}var Ql=null;function o1(n=[],e){return nr.create({name:e,providers:[{provide:Tu,useValue:"platform"},{provide:ym,useValue:new Set([()=>Ql=null])},...n]})}function a1(n=[]){if(Ql)return Ql;let e=o1(n);return Ql=e,mI(),c1(e),e}function c1(n){let e=n.get(jm,null);fi(n,()=>{e?.forEach(t=>t())})}var Qa=(()=>{class n{static __NG_ELEMENT_ID__=l1}return n})();function l1(n){return u1(ti(),wt(),(n&16)===16)}function u1(n,e,t){if(_o(n)&&!t){let i=Ni(n.index,e);return new za(i,i)}else if(n.type&175){let i=e[Ai];return new za(i,e)}return null}var _m=class{constructor(){}supports(e){return vM(e)}create(e){return new xm(e)}},d1=(n,e)=>e,xm=class{length=0;collection;_linkedRecords=null;_unlinkedRecords=null;_previousItHead=null;_itHead=null;_itTail=null;_additionsHead=null;_additionsTail=null;_movesHead=null;_movesTail=null;_removalsHead=null;_removalsTail=null;_identityChangesHead=null;_identityChangesTail=null;_trackByFn;constructor(e){this._trackByFn=e||d1}forEachItem(e){let t;for(t=this._itHead;t!==null;t=t._next)e(t)}forEachOperation(e){let t=this._itHead,i=this._removalsHead,r=0,s=null;for(;t||i;){let o=!i||t&&t.currentIndex<l0(i,r,s)?t:i,a=l0(o,r,s),c=o.currentIndex;if(o===i)r--,i=i._nextRemoved;else if(t=t._next,o.previousIndex==null)r++;else{s||(s=[]);let l=a-r,u=c-r;if(l!=u){for(let d=0;d<l;d++){let h=d<s.length?s[d]:s[d]=0,g=h+d;u<=g&&g<l&&(s[d]=h+1)}let f=o.previousIndex;s[f]=u-l}}a!==c&&e(o,a,c)}}forEachPreviousItem(e){let t;for(t=this._previousItHead;t!==null;t=t._nextPrevious)e(t)}forEachAddedItem(e){let t;for(t=this._additionsHead;t!==null;t=t._nextAdded)e(t)}forEachMovedItem(e){let t;for(t=this._movesHead;t!==null;t=t._nextMoved)e(t)}forEachRemovedItem(e){let t;for(t=this._removalsHead;t!==null;t=t._nextRemoved)e(t)}forEachIdentityChange(e){let t;for(t=this._identityChangesHead;t!==null;t=t._nextIdentityChange)e(t)}diff(e){if(e==null&&(e=[]),!vM(e))throw new Ce(900,!1);return this.check(e)?this:null}onDestroy(){}check(e){this._reset();let t=this._itHead,i=!1,r,s,o;if(Array.isArray(e)){this.length=e.length;for(let a=0;a<this.length;a++)s=e[a],o=this._trackByFn(a,s),t===null||!Object.is(t.trackById,o)?(t=this._mismatch(t,s,o,a),i=!0):(i&&(t=this._verifyReinsertion(t,s,o,a)),Object.is(t.item,s)||this._addIdentityChange(t,s)),t=t._next}else r=0,aI(e,a=>{o=this._trackByFn(r,a),t===null||!Object.is(t.trackById,o)?(t=this._mismatch(t,a,o,r),i=!0):(i&&(t=this._verifyReinsertion(t,a,o,r)),Object.is(t.item,a)||this._addIdentityChange(t,a)),t=t._next,r++}),this.length=r;return this._truncate(t),this.collection=e,this.isDirty}get isDirty(){return this._additionsHead!==null||this._movesHead!==null||this._removalsHead!==null||this._identityChangesHead!==null}_reset(){if(this.isDirty){let e;for(e=this._previousItHead=this._itHead;e!==null;e=e._next)e._nextPrevious=e._next;for(e=this._additionsHead;e!==null;e=e._nextAdded)e.previousIndex=e.currentIndex;for(this._additionsHead=this._additionsTail=null,e=this._movesHead;e!==null;e=e._nextMoved)e.previousIndex=e.currentIndex;this._movesHead=this._movesTail=null,this._removalsHead=this._removalsTail=null,this._identityChangesHead=this._identityChangesTail=null}}_mismatch(e,t,i,r){let s;return e===null?s=this._itTail:(s=e._prev,this._remove(e)),e=this._unlinkedRecords===null?null:this._unlinkedRecords.get(i,null),e!==null?(Object.is(e.item,t)||this._addIdentityChange(e,t),this._reinsertAfter(e,s,r)):(e=this._linkedRecords===null?null:this._linkedRecords.get(i,r),e!==null?(Object.is(e.item,t)||this._addIdentityChange(e,t),this._moveAfter(e,s,r)):e=this._addAfter(new Mm(t,i),s,r)),e}_verifyReinsertion(e,t,i,r){let s=this._unlinkedRecords===null?null:this._unlinkedRecords.get(i,null);return s!==null?e=this._reinsertAfter(s,e._prev,r):e.currentIndex!=r&&(e.currentIndex=r,this._addToMoves(e,r)),e}_truncate(e){for(;e!==null;){let t=e._next;this._addToRemovals(this._unlink(e)),e=t}this._unlinkedRecords!==null&&this._unlinkedRecords.clear(),this._additionsTail!==null&&(this._additionsTail._nextAdded=null),this._movesTail!==null&&(this._movesTail._nextMoved=null),this._itTail!==null&&(this._itTail._next=null),this._removalsTail!==null&&(this._removalsTail._nextRemoved=null),this._identityChangesTail!==null&&(this._identityChangesTail._nextIdentityChange=null)}_reinsertAfter(e,t,i){this._unlinkedRecords!==null&&this._unlinkedRecords.remove(e);let r=e._prevRemoved,s=e._nextRemoved;return r===null?this._removalsHead=s:r._nextRemoved=s,s===null?this._removalsTail=r:s._prevRemoved=r,this._insertAfter(e,t,i),this._addToMoves(e,i),e}_moveAfter(e,t,i){return this._unlink(e),this._insertAfter(e,t,i),this._addToMoves(e,i),e}_addAfter(e,t,i){return this._insertAfter(e,t,i),this._additionsTail===null?this._additionsTail=this._additionsHead=e:this._additionsTail=this._additionsTail._nextAdded=e,e}_insertAfter(e,t,i){let r=t===null?this._itHead:t._next;return e._next=r,e._prev=t,r===null?this._itTail=e:r._prev=e,t===null?this._itHead=e:t._next=e,this._linkedRecords===null&&(this._linkedRecords=new Su),this._linkedRecords.put(e),e.currentIndex=i,e}_remove(e){return this._addToRemovals(this._unlink(e))}_unlink(e){this._linkedRecords!==null&&this._linkedRecords.remove(e);let t=e._prev,i=e._next;return t===null?this._itHead=i:t._next=i,i===null?this._itTail=t:i._prev=t,e}_addToMoves(e,t){return e.previousIndex===t||(this._movesTail===null?this._movesTail=this._movesHead=e:this._movesTail=this._movesTail._nextMoved=e),e}_addToRemovals(e){return this._unlinkedRecords===null&&(this._unlinkedRecords=new Su),this._unlinkedRecords.put(e),e.currentIndex=null,e._nextRemoved=null,this._removalsTail===null?(this._removalsTail=this._removalsHead=e,e._prevRemoved=null):(e._prevRemoved=this._removalsTail,this._removalsTail=this._removalsTail._nextRemoved=e),e}_addIdentityChange(e,t){return e.item=t,this._identityChangesTail===null?this._identityChangesTail=this._identityChangesHead=e:this._identityChangesTail=this._identityChangesTail._nextIdentityChange=e,e}},Mm=class{item;trackById;currentIndex=null;previousIndex=null;_nextPrevious=null;_prev=null;_next=null;_prevDup=null;_nextDup=null;_prevRemoved=null;_nextRemoved=null;_nextAdded=null;_nextMoved=null;_nextIdentityChange=null;constructor(e,t){this.item=e,this.trackById=t}},bm=class{_head=null;_tail=null;add(e){this._head===null?(this._head=this._tail=e,e._nextDup=null,e._prevDup=null):(this._tail._nextDup=e,e._prevDup=this._tail,e._nextDup=null,this._tail=e)}get(e,t){let i;for(i=this._head;i!==null;i=i._nextDup)if((t===null||t<=i.currentIndex)&&Object.is(i.trackById,e))return i;return null}remove(e){let t=e._prevDup,i=e._nextDup;return t===null?this._head=i:t._nextDup=i,i===null?this._tail=t:i._prevDup=t,this._head===null}},Su=class{map=new Map;put(e){let t=e.trackById,i=this.map.get(t);i||(i=new bm,this.map.set(t,i)),i.add(e)}get(e,t){let i=e,r=this.map.get(i);return r?r.get(e,t):null}remove(e){let t=e.trackById;return this.map.get(t).remove(e)&&this.map.delete(t),e}get isEmpty(){return this.map.size===0}clear(){this.map.clear()}};function l0(n,e,t){let i=n.previousIndex;if(i===null)return i;let r=0;return t&&i<t.length&&(r=t[i]),i+e+r}function u0(){return new hg([new _m])}var hg=(()=>{class n{factories;static \u0275prov=Ne({token:n,providedIn:"root",factory:u0});constructor(t){this.factories=t}static create(t,i){if(i!=null){let r=i.factories.slice();t=t.concat(r)}return new n(t)}static extend(t){return{provide:n,useFactory:i=>n.create(t,i||u0()),deps:[[n,new dC,new uC]]}}find(t){let i=this.factories.find(r=>r.supports(t));if(i!=null)return i;throw new Ce(901,!1)}}return n})();function UM(n){let{rootComponent:e,appProviders:t,platformProviders:i,platformRef:r}=n;Nt(8);try{let s=r?.injector??a1(i),o=[FM({}),{provide:Ha,useExisting:e1},...t||[]],a=new xu({providers:o,parent:s,debugName:"",runEnvironmentInitializers:!1});return i1({r3Injector:a.injector,platformInjector:s,rootComponent:e})}catch(s){return Promise.reject(s)}finally{Nt(9)}}function Vu(n){return typeof n=="boolean"?n:n!=null&&n!=="false"}function ur(n){return Jh(n)}function ec(n,e){return qh(n,e?.equal)}var d0=class{[Jn];constructor(e){this[Jn]=e}destroy(){this[Jn].destroy()}};var bn=new Re("");var HM=null;function ni(){return HM}function pg(n){HM??=n}var tc=class{},mg=(()=>{class n{historyGo(t){throw new Error("")}static \u0275fac=function(i){return new(i||n)};static \u0275prov=Ne({token:n,factory:()=>ge(zM),providedIn:"platform"})}return n})();var zM=(()=>{class n extends mg{_location;_history;_doc=ge(bn);constructor(){super(),this._location=window.location,this._history=window.history}getBaseHrefFromDOM(){return ni().getBaseHref(this._doc)}onPopState(t){let i=ni().getGlobalEventTarget(this._doc,"window");return i.addEventListener("popstate",t,!1),()=>i.removeEventListener("popstate",t)}onHashChange(t){let i=ni().getGlobalEventTarget(this._doc,"window");return i.addEventListener("hashchange",t,!1),()=>i.removeEventListener("hashchange",t)}get href(){return this._location.href}get protocol(){return this._location.protocol}get hostname(){return this._location.hostname}get port(){return this._location.port}get pathname(){return this._location.pathname}get search(){return this._location.search}get hash(){return this._location.hash}set pathname(t){this._location.pathname=t}pushState(t,i,r){this._history.pushState(t,i,r)}replaceState(t,i,r){this._history.replaceState(t,i,r)}forward(){this._history.forward()}back(){this._history.back()}historyGo(t=0){this._history.go(t)}getState(){return this._history.state}static \u0275fac=function(i){return new(i||n)};static \u0275prov=Ne({token:n,factory:()=>new n,providedIn:"platform"})}return n})();function GM(n,e){return n?e?n.endsWith("/")?e.startsWith("/")?n+e.slice(1):n+e:e.startsWith("/")?n+e:`${n}/${e}`:n:e}function BM(n){let e=n.search(/#|\?|$/);return n[e-1]==="/"?n.slice(0,e-1)+n.slice(e):n}function Lr(n){return n&&n[0]!=="?"?`?${n}`:n}var Hu=(()=>{class n{historyGo(t){throw new Error("")}static \u0275fac=function(i){return new(i||n)};static \u0275prov=Ne({token:n,factory:()=>ge(WM),providedIn:"root"})}return n})(),jM=new Re(""),WM=(()=>{class n extends Hu{_platformLocation;_baseHref;_removeListenerFns=[];constructor(t,i){super(),this._platformLocation=t,this._baseHref=i??this._platformLocation.getBaseHrefFromDOM()??ge(bn).location?.origin??""}ngOnDestroy(){for(;this._removeListenerFns.length;)this._removeListenerFns.pop()()}onPopState(t){this._removeListenerFns.push(this._platformLocation.onPopState(t),this._platformLocation.onHashChange(t))}getBaseHref(){return this._baseHref}prepareExternalUrl(t){return GM(this._baseHref,t)}path(t=!1){let i=this._platformLocation.pathname+Lr(this._platformLocation.search),r=this._platformLocation.hash;return r&&t?`${i}${r}`:i}pushState(t,i,r,s){let o=this.prepareExternalUrl(r+Lr(s));this._platformLocation.pushState(t,i,o)}replaceState(t,i,r,s){let o=this.prepareExternalUrl(r+Lr(s));this._platformLocation.replaceState(t,i,o)}forward(){this._platformLocation.forward()}back(){this._platformLocation.back()}getState(){return this._platformLocation.getState()}historyGo(t=0){this._platformLocation.historyGo?.(t)}static \u0275fac=function(i){return new(i||n)(Ye(mg),Ye(jM,8))};static \u0275prov=Ne({token:n,factory:n.\u0275fac,providedIn:"root"})}return n})(),Ao=(()=>{class n{_subject=new qt;_basePath;_locationStrategy;_urlChangeListeners=[];_urlChangeSubscription=null;constructor(t){this._locationStrategy=t;let i=this._locationStrategy.getBaseHref();this._basePath=p1(BM(VM(i))),this._locationStrategy.onPopState(r=>{this._subject.next({url:this.path(!0),pop:!0,state:r.state,type:r.type})})}ngOnDestroy(){this._urlChangeSubscription?.unsubscribe(),this._urlChangeListeners=[]}path(t=!1){return this.normalize(this._locationStrategy.path(t))}getState(){return this._locationStrategy.getState()}isCurrentPathEqualTo(t,i=""){return this.path()==this.normalize(t+Lr(i))}normalize(t){return n.stripTrailingSlash(h1(this._basePath,VM(t)))}prepareExternalUrl(t){return t&&t[0]!=="/"&&(t="/"+t),this._locationStrategy.prepareExternalUrl(t)}go(t,i="",r=null){this._locationStrategy.pushState(r,"",t,i),this._notifyUrlChangeListeners(this.prepareExternalUrl(t+Lr(i)),r)}replaceState(t,i="",r=null){this._locationStrategy.replaceState(r,"",t,i),this._notifyUrlChangeListeners(this.prepareExternalUrl(t+Lr(i)),r)}forward(){this._locationStrategy.forward()}back(){this._locationStrategy.back()}historyGo(t=0){this._locationStrategy.historyGo?.(t)}onUrlChange(t){return this._urlChangeListeners.push(t),this._urlChangeSubscription??=this.subscribe(i=>{this._notifyUrlChangeListeners(i.url,i.state)}),()=>{let i=this._urlChangeListeners.indexOf(t);this._urlChangeListeners.splice(i,1),this._urlChangeListeners.length===0&&(this._urlChangeSubscription?.unsubscribe(),this._urlChangeSubscription=null)}}_notifyUrlChangeListeners(t="",i){this._urlChangeListeners.forEach(r=>r(t,i))}subscribe(t,i,r){return this._subject.subscribe({next:t,error:i??void 0,complete:r??void 0})}static normalizeQueryParams=Lr;static joinWithSlash=GM;static stripTrailingSlash=BM;static \u0275fac=function(i){return new(i||n)(Ye(Hu))};static \u0275prov=Ne({token:n,factory:()=>f1(),providedIn:"root"})}return n})();function f1(){return new Ao(Ye(Hu))}function h1(n,e){if(!n||!e.startsWith(n))return e;let t=e.substring(n.length);return t===""||["/",";","?","#"].includes(t[0])?t:e}function VM(n){return n.replace(/\/index.html$/,"")}function p1(n){if(new RegExp("^(https?:)?//").test(n)){let[,t]=n.split(/\/\/[^\/]+/);return t}return n}var zu=class{$implicit;ngForOf;index;count;constructor(e,t,i,r){this.$implicit=e,this.ngForOf=t,this.index=i,this.count=r}get first(){return this.index===0}get last(){return this.index===this.count-1}get even(){return this.index%2===0}get odd(){return!this.even}},kr=(()=>{class n{_viewContainer;_template;_differs;set ngForOf(t){this._ngForOf=t,this._ngForOfDirty=!0}set ngForTrackBy(t){this._trackByFn=t}get ngForTrackBy(){return this._trackByFn}_ngForOf=null;_ngForOfDirty=!0;_differ=null;_trackByFn;constructor(t,i,r){this._viewContainer=t,this._template=i,this._differs=r}set ngForTemplate(t){t&&(this._template=t)}ngDoCheck(){if(this._ngForOfDirty){this._ngForOfDirty=!1;let t=this._ngForOf;!this._differ&&t&&(this._differ=this._differs.find(t).create(this.ngForTrackBy))}if(this._differ){let t=this._differ.diff(this._ngForOf);t&&this._applyChanges(t)}}_applyChanges(t){let i=this._viewContainer;t.forEachOperation((r,s,o)=>{if(r.previousIndex==null)i.createEmbeddedView(this._template,new zu(r.item,this._ngForOf,-1,-1),o===null?void 0:o);else if(o==null)i.remove(s===null?void 0:s);else if(s!==null){let a=i.get(s);i.move(a,o),$M(a,r)}});for(let r=0,s=i.length;r<s;r++){let a=i.get(r).context;a.index=r,a.count=s,a.ngForOf=this._ngForOf}t.forEachIdentityChange(r=>{let s=i.get(r.currentIndex);$M(s,r)})}static ngTemplateContextGuard(t,i){return!0}static \u0275fac=function(i){return new(i||n)(ft(Fr),ft(_s),ft(hg))};static \u0275dir=xn({type:n,selectors:[["","ngFor","","ngForOf",""]],inputs:{ngForOf:"ngForOf",ngForTrackBy:"ngForTrackBy",ngForTemplate:"ngForTemplate"}})}return n})();function $M(n,e){n.context.$implicit=e.item}var nc=(()=>{class n{_viewContainer;_context=new Gu;_thenTemplateRef=null;_elseTemplateRef=null;_thenViewRef=null;_elseViewRef=null;constructor(t,i){this._viewContainer=t,this._thenTemplateRef=i}set ngIf(t){this._context.$implicit=this._context.ngIf=t,this._updateView()}set ngIfThen(t){qM(t,!1),this._thenTemplateRef=t,this._thenViewRef=null,this._updateView()}set ngIfElse(t){qM(t,!1),this._elseTemplateRef=t,this._elseViewRef=null,this._updateView()}_updateView(){this._context.$implicit?this._thenViewRef||(this._viewContainer.clear(),this._elseViewRef=null,this._thenTemplateRef&&(this._thenViewRef=this._viewContainer.createEmbeddedView(this._thenTemplateRef,this._context))):this._elseViewRef||(this._viewContainer.clear(),this._thenViewRef=null,this._elseTemplateRef&&(this._elseViewRef=this._viewContainer.createEmbeddedView(this._elseTemplateRef,this._context)))}static ngIfUseIfTypeGuard;static ngTemplateGuard_ngIf;static ngTemplateContextGuard(t,i){return!0}static \u0275fac=function(i){return new(i||n)(ft(Fr),ft(_s))};static \u0275dir=xn({type:n,selectors:[["","ngIf",""]],inputs:{ngIf:"ngIf",ngIfThen:"ngIfThen",ngIfElse:"ngIfElse"}})}return n})(),Gu=class{$implicit=null;ngIf=null};function qM(n,e){if(n&&!n.createEmbeddedView)throw new Ce(2020,!1)}var Sn=(()=>{class n{static \u0275fac=function(i){return new(i||n)};static \u0275mod=Ts({type:n});static \u0275inj=Ss({})}return n})();function gg(n,e){e=encodeURIComponent(e);for(let t of n.split(";")){let i=t.indexOf("="),[r,s]=i==-1?[t,""]:[t.slice(0,i),t.slice(i+1)];if(r.trim()===e)return decodeURIComponent(s)}return null}var ju="browser",XM="server";function vg(n){return n===ju}function Wu(n){return n===XM}var ic=class{};var Xu=new Re(""),Mg=(()=>{class n{_zone;_plugins;_eventNameToPlugin=new Map;constructor(t,i){this._zone=i,t.forEach(r=>{r.manager=this}),this._plugins=t.slice().reverse()}addEventListener(t,i,r,s){return this._findPluginFor(i).addEventListener(t,i,r,s)}getZone(){return this._zone}_findPluginFor(t){let i=this._eventNameToPlugin.get(t);if(i)return i;if(i=this._plugins.find(s=>s.supports(t)),!i)throw new Ce(5101,!1);return this._eventNameToPlugin.set(t,i),i}static \u0275fac=function(i){return new(i||n)(Ye(Xu),Ye(sn))};static \u0275prov=Ne({token:n,factory:n.\u0275fac})}return n})(),sc=class{_doc;constructor(e){this._doc=e}manager},$u="ng-app-id";function YM(n){for(let e of n)e.remove()}function ZM(n,e){let t=e.createElement("style");return t.textContent=n,t}function m1(n,e,t,i){let r=n.head?.querySelectorAll(`style[${$u}="${e}"],link[${$u}="${e}"]`);if(r)for(let s of r)s.removeAttribute($u),s instanceof HTMLLinkElement?i.set(s.href.slice(s.href.lastIndexOf("/")+1),{usage:0,elements:[s]}):s.textContent&&t.set(s.textContent,{usage:0,elements:[s]})}function _g(n,e){let t=e.createElement("link");return t.setAttribute("rel","stylesheet"),t.setAttribute("href",n),t}var bg=(()=>{class n{doc;appId;nonce;inline=new Map;external=new Map;hosts=new Set;isServer;constructor(t,i,r,s={}){this.doc=t,this.appId=i,this.nonce=r,this.isServer=Wu(s),m1(t,i,this.inline,this.external),this.hosts.add(t.head)}addStyles(t,i){for(let r of t)this.addUsage(r,this.inline,ZM);i?.forEach(r=>this.addUsage(r,this.external,_g))}removeStyles(t,i){for(let r of t)this.removeUsage(r,this.inline);i?.forEach(r=>this.removeUsage(r,this.external))}addUsage(t,i,r){let s=i.get(t);s?s.usage++:i.set(t,{usage:1,elements:[...this.hosts].map(o=>this.addElement(o,r(t,this.doc)))})}removeUsage(t,i){let r=i.get(t);r&&(r.usage--,r.usage<=0&&(YM(r.elements),i.delete(t)))}ngOnDestroy(){for(let[,{elements:t}]of[...this.inline,...this.external])YM(t);this.hosts.clear()}addHost(t){this.hosts.add(t);for(let[i,{elements:r}]of this.inline)r.push(this.addElement(t,ZM(i,this.doc)));for(let[i,{elements:r}]of this.external)r.push(this.addElement(t,_g(i,this.doc)))}removeHost(t){this.hosts.delete(t)}addElement(t,i){return this.nonce&&i.setAttribute("nonce",this.nonce),this.isServer&&i.setAttribute($u,this.appId),t.appendChild(i)}static \u0275fac=function(i){return new(i||n)(Ye(bn),Ye(Gm),Ye(Wm,8),Ye(ws))};static \u0275prov=Ne({token:n,factory:n.\u0275fac})}return n})(),yg={svg:"http://www.w3.org/2000/svg",xhtml:"http://www.w3.org/1999/xhtml",xlink:"http://www.w3.org/1999/xlink",xml:"http://www.w3.org/XML/1998/namespace",xmlns:"http://www.w3.org/2000/xmlns/",math:"http://www.w3.org/1998/Math/MathML"},Sg=/%COMP%/g;var KM="%COMP%",g1=`_nghost-${KM}`,v1=`_ngcontent-${KM}`,y1=!0,_1=new Re("",{providedIn:"root",factory:()=>y1});function x1(n){return v1.replace(Sg,n)}function M1(n){return g1.replace(Sg,n)}function QM(n,e){return e.map(t=>t.replace(Sg,n))}var Eg=(()=>{class n{eventManager;sharedStylesHost;appId;removeStylesOnCompDestroy;doc;platformId;ngZone;nonce;tracingService;rendererByCompId=new Map;defaultRenderer;platformIsServer;constructor(t,i,r,s,o,a,c,l=null,u=null){this.eventManager=t,this.sharedStylesHost=i,this.appId=r,this.removeStylesOnCompDestroy=s,this.doc=o,this.platformId=a,this.ngZone=c,this.nonce=l,this.tracingService=u,this.platformIsServer=Wu(a),this.defaultRenderer=new oc(t,o,c,this.platformIsServer,this.tracingService)}createRenderer(t,i){if(!t||!i)return this.defaultRenderer;this.platformIsServer&&i.encapsulation===Pi.ShadowDom&&(i=tt(le({},i),{encapsulation:Pi.Emulated}));let r=this.getOrCreateRenderer(t,i);return r instanceof qu?r.applyToHost(t):r instanceof ac&&r.applyStyles(),r}getOrCreateRenderer(t,i){let r=this.rendererByCompId,s=r.get(i.id);if(!s){let o=this.doc,a=this.ngZone,c=this.eventManager,l=this.sharedStylesHost,u=this.removeStylesOnCompDestroy,f=this.platformIsServer,d=this.tracingService;switch(i.encapsulation){case Pi.Emulated:s=new qu(c,l,i,this.appId,u,o,a,f,d);break;case Pi.ShadowDom:return new xg(c,l,t,i,o,a,this.nonce,f,d);default:s=new ac(c,l,i,u,o,a,f,d);break}r.set(i.id,s)}return s}ngOnDestroy(){this.rendererByCompId.clear()}componentReplaced(t){this.rendererByCompId.delete(t)}static \u0275fac=function(i){return new(i||n)(Ye(Mg),Ye(bg),Ye(Gm),Ye(_1),Ye(bn),Ye(ws),Ye(sn),Ye(Wm),Ye(Pu,8))};static \u0275prov=Ne({token:n,factory:n.\u0275fac})}return n})(),oc=class{eventManager;doc;ngZone;platformIsServer;tracingService;data=Object.create(null);throwOnSyntheticProps=!0;constructor(e,t,i,r,s){this.eventManager=e,this.doc=t,this.ngZone=i,this.platformIsServer=r,this.tracingService=s}destroy(){}destroyNode=null;createElement(e,t){return t?this.doc.createElementNS(yg[t]||t,e):this.doc.createElement(e)}createComment(e){return this.doc.createComment(e)}createText(e){return this.doc.createTextNode(e)}appendChild(e,t){(JM(e)?e.content:e).appendChild(t)}insertBefore(e,t,i){e&&(JM(e)?e.content:e).insertBefore(t,i)}removeChild(e,t){t.remove()}selectRootElement(e,t){let i=typeof e=="string"?this.doc.querySelector(e):e;if(!i)throw new Ce(-5104,!1);return t||(i.textContent=""),i}parentNode(e){return e.parentNode}nextSibling(e){return e.nextSibling}setAttribute(e,t,i,r){if(r){t=r+":"+t;let s=yg[r];s?e.setAttributeNS(s,t,i):e.setAttribute(t,i)}else e.setAttribute(t,i)}removeAttribute(e,t,i){if(i){let r=yg[i];r?e.removeAttributeNS(r,t):e.removeAttribute(`${i}:${t}`)}else e.removeAttribute(t)}addClass(e,t){e.classList.add(t)}removeClass(e,t){e.classList.remove(t)}setStyle(e,t,i,r){r&(rr.DashCase|rr.Important)?e.style.setProperty(t,i,r&rr.Important?"important":""):e.style[t]=i}removeStyle(e,t,i){i&rr.DashCase?e.style.removeProperty(t):e.style[t]=""}setProperty(e,t,i){e!=null&&(e[t]=i)}setValue(e,t){e.nodeValue=t}listen(e,t,i,r){if(typeof e=="string"&&(e=ni().getGlobalEventTarget(this.doc,e),!e))throw new Ce(5102,!1);let s=this.decoratePreventDefault(i);return this.tracingService?.wrapEventListener&&(s=this.tracingService.wrapEventListener(e,t,s)),this.eventManager.addEventListener(e,t,s,r)}decoratePreventDefault(e){return t=>{if(t==="__ngUnwrap__")return e;(this.platformIsServer?this.ngZone.runGuarded(()=>e(t)):e(t))===!1&&t.preventDefault()}}};function JM(n){return n.tagName==="TEMPLATE"&&n.content!==void 0}var xg=class extends oc{sharedStylesHost;hostEl;shadowRoot;constructor(e,t,i,r,s,o,a,c,l){super(e,s,o,c,l),this.sharedStylesHost=t,this.hostEl=i,this.shadowRoot=i.attachShadow({mode:"open"}),this.sharedStylesHost.addHost(this.shadowRoot);let u=r.styles;u=QM(r.id,u);for(let d of u){let h=document.createElement("style");a&&h.setAttribute("nonce",a),h.textContent=d,this.shadowRoot.appendChild(h)}let f=r.getExternalStyles?.();if(f)for(let d of f){let h=_g(d,s);a&&h.setAttribute("nonce",a),this.shadowRoot.appendChild(h)}}nodeOrShadowRoot(e){return e===this.hostEl?this.shadowRoot:e}appendChild(e,t){return super.appendChild(this.nodeOrShadowRoot(e),t)}insertBefore(e,t,i){return super.insertBefore(this.nodeOrShadowRoot(e),t,i)}removeChild(e,t){return super.removeChild(null,t)}parentNode(e){return this.nodeOrShadowRoot(super.parentNode(this.nodeOrShadowRoot(e)))}destroy(){this.sharedStylesHost.removeHost(this.shadowRoot)}},ac=class extends oc{sharedStylesHost;removeStylesOnCompDestroy;styles;styleUrls;constructor(e,t,i,r,s,o,a,c,l){super(e,s,o,a,c),this.sharedStylesHost=t,this.removeStylesOnCompDestroy=r;let u=i.styles;this.styles=l?QM(l,u):u,this.styleUrls=i.getExternalStyles?.(l)}applyStyles(){this.sharedStylesHost.addStyles(this.styles,this.styleUrls)}destroy(){this.removeStylesOnCompDestroy&&this.sharedStylesHost.removeStyles(this.styles,this.styleUrls)}},qu=class extends ac{contentAttr;hostAttr;constructor(e,t,i,r,s,o,a,c,l){let u=r+"-"+i.id;super(e,t,i,s,o,a,c,l,u),this.contentAttr=x1(u),this.hostAttr=M1(u)}applyToHost(e){this.applyStyles(),this.setAttribute(e,this.hostAttr,"")}createElement(e,t){let i=super.createElement(e,t);return super.setAttribute(i,this.contentAttr,""),i}};var Yu=class n extends tc{supportsDOMEvents=!0;static makeCurrent(){pg(new n)}onAndCancel(e,t,i,r){return e.addEventListener(t,i,r),()=>{e.removeEventListener(t,i,r)}}dispatchEvent(e,t){e.dispatchEvent(t)}remove(e){e.remove()}createElement(e,t){return t=t||this.getDefaultDocument(),t.createElement(e)}createHtmlDocument(){return document.implementation.createHTMLDocument("fakeTitle")}getDefaultDocument(){return document}isElementNode(e){return e.nodeType===Node.ELEMENT_NODE}isShadowRoot(e){return e instanceof DocumentFragment}getGlobalEventTarget(e,t){return t==="window"?window:t==="document"?e:t==="body"?e.body:null}getBaseHref(e){let t=b1();return t==null?null:S1(t)}resetBaseElement(){cc=null}getUserAgent(){return window.navigator.userAgent}getCookie(e){return gg(document.cookie,e)}},cc=null;function b1(){return cc=cc||document.head.querySelector("base"),cc?cc.getAttribute("href"):null}function S1(n){return new URL(n,document.baseURI).pathname}var E1=(()=>{class n{build(){return new XMLHttpRequest}static \u0275fac=function(i){return new(i||n)};static \u0275prov=Ne({token:n,factory:n.\u0275fac})}return n})(),tb=(()=>{class n extends sc{constructor(t){super(t)}supports(t){return!0}addEventListener(t,i,r,s){return t.addEventListener(i,r,s),()=>this.removeEventListener(t,i,r,s)}removeEventListener(t,i,r,s){return t.removeEventListener(i,r,s)}static \u0275fac=function(i){return new(i||n)(Ye(bn))};static \u0275prov=Ne({token:n,factory:n.\u0275fac})}return n})(),eb=["alt","control","meta","shift"],w1={"\b":"Backspace","	":"Tab","\x7F":"Delete","\x1B":"Escape",Del:"Delete",Esc:"Escape",Left:"ArrowLeft",Right:"ArrowRight",Up:"ArrowUp",Down:"ArrowDown",Menu:"ContextMenu",Scroll:"ScrollLock",Win:"OS"},C1={alt:n=>n.altKey,control:n=>n.ctrlKey,meta:n=>n.metaKey,shift:n=>n.shiftKey},nb=(()=>{class n extends sc{constructor(t){super(t)}supports(t){return n.parseEventName(t)!=null}addEventListener(t,i,r,s){let o=n.parseEventName(i),a=n.eventCallback(o.fullKey,r,this.manager.getZone());return this.manager.getZone().runOutsideAngular(()=>ni().onAndCancel(t,o.domEventName,a,s))}static parseEventName(t){let i=t.toLowerCase().split("."),r=i.shift();if(i.length===0||!(r==="keydown"||r==="keyup"))return null;let s=n._normalizeKey(i.pop()),o="",a=i.indexOf("code");if(a>-1&&(i.splice(a,1),o="code."),eb.forEach(l=>{let u=i.indexOf(l);u>-1&&(i.splice(u,1),o+=l+".")}),o+=s,i.length!=0||s.length===0)return null;let c={};return c.domEventName=r,c.fullKey=o,c}static matchEventFullKeyCode(t,i){let r=w1[t.key]||t.key,s="";return i.indexOf("code.")>-1&&(r=t.code,s="code."),r==null||!r?!1:(r=r.toLowerCase(),r===" "?r="space":r==="."&&(r="dot"),eb.forEach(o=>{if(o!==r){let a=C1[o];a(t)&&(s+=o+".")}}),s+=r,s===i)}static eventCallback(t,i,r){return s=>{n.matchEventFullKeyCode(s,t)&&r.runGuarded(()=>i(s))}}static _normalizeKey(t){return t==="esc"?"escape":t}static \u0275fac=function(i){return new(i||n)(Ye(bn))};static \u0275prov=Ne({token:n,factory:n.\u0275fac})}return n})();function wg(n,e,t){return UM(le({rootComponent:n,platformRef:t?.platformRef},T1(e)))}function T1(n){return{appProviders:[...N1,...n?.providers??[]],platformProviders:R1}}function D1(){Yu.makeCurrent()}function A1(){return new ir}function I1(){return Dx(document),document}var R1=[{provide:ws,useValue:ju},{provide:jm,useValue:D1,multi:!0},{provide:bn,useFactory:I1}];var N1=[{provide:Tu,useValue:"root"},{provide:ir,useFactory:A1},{provide:Xu,useClass:tb,multi:!0,deps:[bn]},{provide:Xu,useClass:nb,multi:!0,deps:[bn]},Eg,bg,Mg,{provide:mo,useExisting:Eg},{provide:ic,useClass:E1},[]];var ib=(()=>{class n{_doc;constructor(t){this._doc=t}getTitle(){return this._doc.title}setTitle(t){this._doc.title=t||""}static \u0275fac=function(i){return new(i||n)(Ye(bn))};static \u0275prov=Ne({token:n,factory:n.\u0275fac,providedIn:"root"})}return n})();var Ze="primary",xc=Symbol("RouteTitle"),Ig=class{params;constructor(e){this.params=e||{}}has(e){return Object.prototype.hasOwnProperty.call(this.params,e)}get(e){if(this.has(e)){let t=this.params[e];return Array.isArray(t)?t[0]:t}return null}getAll(e){if(this.has(e)){let t=this.params[e];return Array.isArray(t)?t:[t]}return[]}get keys(){return Object.keys(this.params)}};function Fo(n){return new Ig(n)}function O1(n,e,t){let i=t.path.split("/");if(i.length>n.length||t.pathMatch==="full"&&(e.hasChildren()||i.length<n.length))return null;let r={};for(let s=0;s<i.length;s++){let o=i[s],a=n[s];if(o[0]===":")r[o.substring(1)]=a;else if(o!==a.path)return null}return{consumed:n.slice(0,i.length),posParams:r}}function F1(n,e){if(n.length!==e.length)return!1;for(let t=0;t<n.length;++t)if(!Li(n[t],e[t]))return!1;return!0}function Li(n,e){let t=n?Rg(n):void 0,i=e?Rg(e):void 0;if(!t||!i||t.length!=i.length)return!1;let r;for(let s=0;s<t.length;s++)if(r=t[s],!db(n[r],e[r]))return!1;return!0}function Rg(n){return[...Object.keys(n),...Object.getOwnPropertySymbols(n)]}function db(n,e){if(Array.isArray(n)&&Array.isArray(e)){if(n.length!==e.length)return!1;let t=[...n].sort(),i=[...e].sort();return t.every((r,s)=>i[s]===r)}else return n===e}function fb(n){return n.length>0?n[n.length-1]:null}function Vr(n){return cp(n)?n:Ds(n)?Vt(Promise.resolve(n)):ze(n)}var L1={exact:pb,subset:mb},hb={exact:k1,subset:U1,ignored:()=>!0};function rb(n,e,t){return L1[t.paths](n.root,e.root,t.matrixParams)&&hb[t.queryParams](n.queryParams,e.queryParams)&&!(t.fragment==="exact"&&n.fragment!==e.fragment)}function k1(n,e){return Li(n,e)}function pb(n,e,t){if(!Is(n.segments,e.segments)||!Ku(n.segments,e.segments,t)||n.numberOfChildren!==e.numberOfChildren)return!1;for(let i in e.children)if(!n.children[i]||!pb(n.children[i],e.children[i],t))return!1;return!0}function U1(n,e){return Object.keys(e).length<=Object.keys(n).length&&Object.keys(e).every(t=>db(n[t],e[t]))}function mb(n,e,t){return gb(n,e,e.segments,t)}function gb(n,e,t,i){if(n.segments.length>t.length){let r=n.segments.slice(0,t.length);return!(!Is(r,t)||e.hasChildren()||!Ku(r,t,i))}else if(n.segments.length===t.length){if(!Is(n.segments,t)||!Ku(n.segments,t,i))return!1;for(let r in e.children)if(!n.children[r]||!mb(n.children[r],e.children[r],i))return!1;return!0}else{let r=t.slice(0,n.segments.length),s=t.slice(n.segments.length);return!Is(n.segments,r)||!Ku(n.segments,r,i)||!n.children[Ze]?!1:gb(n.children[Ze],e,s,i)}}function Ku(n,e,t){return e.every((i,r)=>hb[t](n[r].parameters,i.parameters))}var fr=class{root;queryParams;fragment;_queryParamMap;constructor(e=new _t([],{}),t={},i=null){this.root=e,this.queryParams=t,this.fragment=i}get queryParamMap(){return this._queryParamMap??=Fo(this.queryParams),this._queryParamMap}toString(){return H1.serialize(this)}},_t=class{segments;children;parent=null;constructor(e,t){this.segments=e,this.children=t,Object.values(t).forEach(i=>i.parent=this)}hasChildren(){return this.numberOfChildren>0}get numberOfChildren(){return Object.keys(this.children).length}toString(){return Qu(this)}},As=class{path;parameters;_parameterMap;constructor(e,t){this.path=e,this.parameters=t}get parameterMap(){return this._parameterMap??=Fo(this.parameters),this._parameterMap}toString(){return yb(this)}};function B1(n,e){return Is(n,e)&&n.every((t,i)=>Li(t.parameters,e[i].parameters))}function Is(n,e){return n.length!==e.length?!1:n.every((t,i)=>t.path===e[i].path)}function V1(n,e){let t=[];return Object.entries(n.children).forEach(([i,r])=>{i===Ze&&(t=t.concat(e(r,i)))}),Object.entries(n.children).forEach(([i,r])=>{i!==Ze&&(t=t.concat(e(r,i)))}),t}var fd=(()=>{class n{static \u0275fac=function(i){return new(i||n)};static \u0275prov=Ne({token:n,factory:()=>new Lo,providedIn:"root"})}return n})(),Lo=class{parse(e){let t=new Pg(e);return new fr(t.parseRootSegment(),t.parseQueryParams(),t.parseFragment())}serialize(e){let t=`/${lc(e.root,!0)}`,i=j1(e.queryParams),r=typeof e.fragment=="string"?`#${z1(e.fragment)}`:"";return`${t}${i}${r}`}},H1=new Lo;function Qu(n){return n.segments.map(e=>yb(e)).join("/")}function lc(n,e){if(!n.hasChildren())return Qu(n);if(e){let t=n.children[Ze]?lc(n.children[Ze],!1):"",i=[];return Object.entries(n.children).forEach(([r,s])=>{r!==Ze&&i.push(`${r}:${lc(s,!1)}`)}),i.length>0?`${t}(${i.join("//")})`:t}else{let t=V1(n,(i,r)=>r===Ze?[lc(n.children[Ze],!1)]:[`${r}:${lc(i,!1)}`]);return Object.keys(n.children).length===1&&n.children[Ze]!=null?`${Qu(n)}/${t[0]}`:`${Qu(n)}/(${t.join("//")})`}}function vb(n){return encodeURIComponent(n).replace(/%40/g,"@").replace(/%3A/gi,":").replace(/%24/g,"$").replace(/%2C/gi,",")}function Zu(n){return vb(n).replace(/%3B/gi,";")}function z1(n){return encodeURI(n)}function Ng(n){return vb(n).replace(/\(/g,"%28").replace(/\)/g,"%29").replace(/%26/gi,"&")}function ed(n){return decodeURIComponent(n)}function sb(n){return ed(n.replace(/\+/g,"%20"))}function yb(n){return`${Ng(n.path)}${G1(n.parameters)}`}function G1(n){return Object.entries(n).map(([e,t])=>`;${Ng(e)}=${Ng(t)}`).join("")}function j1(n){let e=Object.entries(n).map(([t,i])=>Array.isArray(i)?i.map(r=>`${Zu(t)}=${Zu(r)}`).join("&"):`${Zu(t)}=${Zu(i)}`).filter(t=>t);return e.length?`?${e.join("&")}`:""}var W1=/^[^\/()?;#]+/;function Cg(n){let e=n.match(W1);return e?e[0]:""}var $1=/^[^\/()?;=#]+/;function q1(n){let e=n.match($1);return e?e[0]:""}var X1=/^[^=?&#]+/;function Y1(n){let e=n.match(X1);return e?e[0]:""}var Z1=/^[^&#]+/;function J1(n){let e=n.match(Z1);return e?e[0]:""}var Pg=class{url;remaining;constructor(e){this.url=e,this.remaining=e}parseRootSegment(){return this.consumeOptional("/"),this.remaining===""||this.peekStartsWith("?")||this.peekStartsWith("#")?new _t([],{}):new _t([],this.parseChildren())}parseQueryParams(){let e={};if(this.consumeOptional("?"))do this.parseQueryParam(e);while(this.consumeOptional("&"));return e}parseFragment(){return this.consumeOptional("#")?decodeURIComponent(this.remaining):null}parseChildren(){if(this.remaining==="")return{};this.consumeOptional("/");let e=[];for(this.peekStartsWith("(")||e.push(this.parseSegment());this.peekStartsWith("/")&&!this.peekStartsWith("//")&&!this.peekStartsWith("/(");)this.capture("/"),e.push(this.parseSegment());let t={};this.peekStartsWith("/(")&&(this.capture("/"),t=this.parseParens(!0));let i={};return this.peekStartsWith("(")&&(i=this.parseParens(!1)),(e.length>0||Object.keys(t).length>0)&&(i[Ze]=new _t(e,t)),i}parseSegment(){let e=Cg(this.remaining);if(e===""&&this.peekStartsWith(";"))throw new Ce(4009,!1);return this.capture(e),new As(ed(e),this.parseMatrixParams())}parseMatrixParams(){let e={};for(;this.consumeOptional(";");)this.parseParam(e);return e}parseParam(e){let t=q1(this.remaining);if(!t)return;this.capture(t);let i="";if(this.consumeOptional("=")){let r=Cg(this.remaining);r&&(i=r,this.capture(i))}e[ed(t)]=ed(i)}parseQueryParam(e){let t=Y1(this.remaining);if(!t)return;this.capture(t);let i="";if(this.consumeOptional("=")){let o=J1(this.remaining);o&&(i=o,this.capture(i))}let r=sb(t),s=sb(i);if(e.hasOwnProperty(r)){let o=e[r];Array.isArray(o)||(o=[o],e[r]=o),o.push(s)}else e[r]=s}parseParens(e){let t={};for(this.capture("(");!this.consumeOptional(")")&&this.remaining.length>0;){let i=Cg(this.remaining),r=this.remaining[i.length];if(r!=="/"&&r!==")"&&r!==";")throw new Ce(4010,!1);let s;i.indexOf(":")>-1?(s=i.slice(0,i.indexOf(":")),this.capture(s),this.capture(":")):e&&(s=Ze);let o=this.parseChildren();t[s]=Object.keys(o).length===1?o[Ze]:new _t([],o),this.consumeOptional("//")}return t}peekStartsWith(e){return this.remaining.startsWith(e)}consumeOptional(e){return this.peekStartsWith(e)?(this.remaining=this.remaining.substring(e.length),!0):!1}capture(e){if(!this.consumeOptional(e))throw new Ce(4011,!1)}};function _b(n){return n.segments.length>0?new _t([],{[Ze]:n}):n}function xb(n){let e={};for(let[i,r]of Object.entries(n.children)){let s=xb(r);if(i===Ze&&s.segments.length===0&&s.hasChildren())for(let[o,a]of Object.entries(s.children))e[o]=a;else(s.segments.length>0||s.hasChildren())&&(e[i]=s)}let t=new _t(n.segments,e);return K1(t)}function K1(n){if(n.numberOfChildren===1&&n.children[Ze]){let e=n.children[Ze];return new _t(n.segments.concat(e.segments),e.children)}return n}function ko(n){return n instanceof fr}function Q1(n,e,t=null,i=null){let r=Mb(n);return bb(r,e,t,i)}function Mb(n){let e;function t(s){let o={};for(let c of s.children){let l=t(c);o[c.outlet]=l}let a=new _t(s.url,o);return s===n&&(e=a),a}let i=t(n.root),r=_b(i);return e??r}function bb(n,e,t,i){let r=n;for(;r.parent;)r=r.parent;if(e.length===0)return Tg(r,r,r,t,i);let s=eR(e);if(s.toRoot())return Tg(r,r,new _t([],{}),t,i);let o=tR(s,r,n),a=o.processChildren?dc(o.segmentGroup,o.index,s.commands):Eb(o.segmentGroup,o.index,s.commands);return Tg(r,o.segmentGroup,a,t,i)}function nd(n){return typeof n=="object"&&n!=null&&!n.outlets&&!n.segmentPath}function hc(n){return typeof n=="object"&&n!=null&&n.outlets}function Tg(n,e,t,i,r){let s={};i&&Object.entries(i).forEach(([c,l])=>{s[c]=Array.isArray(l)?l.map(u=>`${u}`):`${l}`});let o;n===e?o=t:o=Sb(n,e,t);let a=_b(xb(o));return new fr(a,s,r)}function Sb(n,e,t){let i={};return Object.entries(n.children).forEach(([r,s])=>{s===e?i[r]=t:i[r]=Sb(s,e,t)}),new _t(n.segments,i)}var id=class{isAbsolute;numberOfDoubleDots;commands;constructor(e,t,i){if(this.isAbsolute=e,this.numberOfDoubleDots=t,this.commands=i,e&&i.length>0&&nd(i[0]))throw new Ce(4003,!1);let r=i.find(hc);if(r&&r!==fb(i))throw new Ce(4004,!1)}toRoot(){return this.isAbsolute&&this.commands.length===1&&this.commands[0]=="/"}};function eR(n){if(typeof n[0]=="string"&&n.length===1&&n[0]==="/")return new id(!0,0,n);let e=0,t=!1,i=n.reduce((r,s,o)=>{if(typeof s=="object"&&s!=null){if(s.outlets){let a={};return Object.entries(s.outlets).forEach(([c,l])=>{a[c]=typeof l=="string"?l.split("/"):l}),[...r,{outlets:a}]}if(s.segmentPath)return[...r,s.segmentPath]}return typeof s!="string"?[...r,s]:o===0?(s.split("/").forEach((a,c)=>{c==0&&a==="."||(c==0&&a===""?t=!0:a===".."?e++:a!=""&&r.push(a))}),r):[...r,s]},[]);return new id(t,e,i)}var No=class{segmentGroup;processChildren;index;constructor(e,t,i){this.segmentGroup=e,this.processChildren=t,this.index=i}};function tR(n,e,t){if(n.isAbsolute)return new No(e,!0,0);if(!t)return new No(e,!1,NaN);if(t.parent===null)return new No(t,!0,0);let i=nd(n.commands[0])?0:1,r=t.segments.length-1+i;return nR(t,r,n.numberOfDoubleDots)}function nR(n,e,t){let i=n,r=e,s=t;for(;s>r;){if(s-=r,i=i.parent,!i)throw new Ce(4005,!1);r=i.segments.length}return new No(i,!1,r-s)}function iR(n){return hc(n[0])?n[0].outlets:{[Ze]:n}}function Eb(n,e,t){if(n??=new _t([],{}),n.segments.length===0&&n.hasChildren())return dc(n,e,t);let i=rR(n,e,t),r=t.slice(i.commandIndex);if(i.match&&i.pathIndex<n.segments.length){let s=new _t(n.segments.slice(0,i.pathIndex),{});return s.children[Ze]=new _t(n.segments.slice(i.pathIndex),n.children),dc(s,0,r)}else return i.match&&r.length===0?new _t(n.segments,{}):i.match&&!n.hasChildren()?Og(n,e,t):i.match?dc(n,0,r):Og(n,e,t)}function dc(n,e,t){if(t.length===0)return new _t(n.segments,{});{let i=iR(t),r={};if(Object.keys(i).some(s=>s!==Ze)&&n.children[Ze]&&n.numberOfChildren===1&&n.children[Ze].segments.length===0){let s=dc(n.children[Ze],e,t);return new _t(n.segments,s.children)}return Object.entries(i).forEach(([s,o])=>{typeof o=="string"&&(o=[o]),o!==null&&(r[s]=Eb(n.children[s],e,o))}),Object.entries(n.children).forEach(([s,o])=>{i[s]===void 0&&(r[s]=o)}),new _t(n.segments,r)}}function rR(n,e,t){let i=0,r=e,s={match:!1,pathIndex:0,commandIndex:0};for(;r<n.segments.length;){if(i>=t.length)return s;let o=n.segments[r],a=t[i];if(hc(a))break;let c=`${a}`,l=i<t.length-1?t[i+1]:null;if(r>0&&c===void 0)break;if(c&&l&&typeof l=="object"&&l.outlets===void 0){if(!ab(c,l,o))return s;i+=2}else{if(!ab(c,{},o))return s;i++}r++}return{match:!0,pathIndex:r,commandIndex:i}}function Og(n,e,t){let i=n.segments.slice(0,e),r=0;for(;r<t.length;){let s=t[r];if(hc(s)){let c=sR(s.outlets);return new _t(i,c)}if(r===0&&nd(t[0])){let c=n.segments[e];i.push(new As(c.path,ob(t[0]))),r++;continue}let o=hc(s)?s.outlets[Ze]:`${s}`,a=r<t.length-1?t[r+1]:null;o&&a&&nd(a)?(i.push(new As(o,ob(a))),r+=2):(i.push(new As(o,{})),r++)}return new _t(i,{})}function sR(n){let e={};return Object.entries(n).forEach(([t,i])=>{typeof i=="string"&&(i=[i]),i!==null&&(e[t]=Og(new _t([],{}),0,i))}),e}function ob(n){let e={};return Object.entries(n).forEach(([t,i])=>e[t]=`${i}`),e}function ab(n,e,t){return n==t.path&&Li(e,t.parameters)}var td="imperative",fn=function(n){return n[n.NavigationStart=0]="NavigationStart",n[n.NavigationEnd=1]="NavigationEnd",n[n.NavigationCancel=2]="NavigationCancel",n[n.NavigationError=3]="NavigationError",n[n.RoutesRecognized=4]="RoutesRecognized",n[n.ResolveStart=5]="ResolveStart",n[n.ResolveEnd=6]="ResolveEnd",n[n.GuardsCheckStart=7]="GuardsCheckStart",n[n.GuardsCheckEnd=8]="GuardsCheckEnd",n[n.RouteConfigLoadStart=9]="RouteConfigLoadStart",n[n.RouteConfigLoadEnd=10]="RouteConfigLoadEnd",n[n.ChildActivationStart=11]="ChildActivationStart",n[n.ChildActivationEnd=12]="ChildActivationEnd",n[n.ActivationStart=13]="ActivationStart",n[n.ActivationEnd=14]="ActivationEnd",n[n.Scroll=15]="Scroll",n[n.NavigationSkipped=16]="NavigationSkipped",n}(fn||{}),ii=class{id;url;constructor(e,t){this.id=e,this.url=t}},Uo=class extends ii{type=fn.NavigationStart;navigationTrigger;restoredState;constructor(e,t,i="imperative",r=null){super(e,t),this.navigationTrigger=i,this.restoredState=r}toString(){return`NavigationStart(id: ${this.id}, url: '${this.url}')`}},Ur=class extends ii{urlAfterRedirects;type=fn.NavigationEnd;constructor(e,t,i){super(e,t),this.urlAfterRedirects=i}toString(){return`NavigationEnd(id: ${this.id}, url: '${this.url}', urlAfterRedirects: '${this.urlAfterRedirects}')`}},Gn=function(n){return n[n.Redirect=0]="Redirect",n[n.SupersededByNewNavigation=1]="SupersededByNewNavigation",n[n.NoDataFromResolver=2]="NoDataFromResolver",n[n.GuardRejected=3]="GuardRejected",n}(Gn||{}),rd=function(n){return n[n.IgnoredSameUrlNavigation=0]="IgnoredSameUrlNavigation",n[n.IgnoredByUrlHandlingStrategy=1]="IgnoredByUrlHandlingStrategy",n}(rd||{}),dr=class extends ii{reason;code;type=fn.NavigationCancel;constructor(e,t,i,r){super(e,t),this.reason=i,this.code=r}toString(){return`NavigationCancel(id: ${this.id}, url: '${this.url}')`}},Br=class extends ii{reason;code;type=fn.NavigationSkipped;constructor(e,t,i,r){super(e,t),this.reason=i,this.code=r}},pc=class extends ii{error;target;type=fn.NavigationError;constructor(e,t,i,r){super(e,t),this.error=i,this.target=r}toString(){return`NavigationError(id: ${this.id}, url: '${this.url}', error: ${this.error})`}},sd=class extends ii{urlAfterRedirects;state;type=fn.RoutesRecognized;constructor(e,t,i,r){super(e,t),this.urlAfterRedirects=i,this.state=r}toString(){return`RoutesRecognized(id: ${this.id}, url: '${this.url}', urlAfterRedirects: '${this.urlAfterRedirects}', state: ${this.state})`}},Fg=class extends ii{urlAfterRedirects;state;type=fn.GuardsCheckStart;constructor(e,t,i,r){super(e,t),this.urlAfterRedirects=i,this.state=r}toString(){return`GuardsCheckStart(id: ${this.id}, url: '${this.url}', urlAfterRedirects: '${this.urlAfterRedirects}', state: ${this.state})`}},Lg=class extends ii{urlAfterRedirects;state;shouldActivate;type=fn.GuardsCheckEnd;constructor(e,t,i,r,s){super(e,t),this.urlAfterRedirects=i,this.state=r,this.shouldActivate=s}toString(){return`GuardsCheckEnd(id: ${this.id}, url: '${this.url}', urlAfterRedirects: '${this.urlAfterRedirects}', state: ${this.state}, shouldActivate: ${this.shouldActivate})`}},kg=class extends ii{urlAfterRedirects;state;type=fn.ResolveStart;constructor(e,t,i,r){super(e,t),this.urlAfterRedirects=i,this.state=r}toString(){return`ResolveStart(id: ${this.id}, url: '${this.url}', urlAfterRedirects: '${this.urlAfterRedirects}', state: ${this.state})`}},Ug=class extends ii{urlAfterRedirects;state;type=fn.ResolveEnd;constructor(e,t,i,r){super(e,t),this.urlAfterRedirects=i,this.state=r}toString(){return`ResolveEnd(id: ${this.id}, url: '${this.url}', urlAfterRedirects: '${this.urlAfterRedirects}', state: ${this.state})`}},Bg=class{route;type=fn.RouteConfigLoadStart;constructor(e){this.route=e}toString(){return`RouteConfigLoadStart(path: ${this.route.path})`}},Vg=class{route;type=fn.RouteConfigLoadEnd;constructor(e){this.route=e}toString(){return`RouteConfigLoadEnd(path: ${this.route.path})`}},Hg=class{snapshot;type=fn.ChildActivationStart;constructor(e){this.snapshot=e}toString(){return`ChildActivationStart(path: '${this.snapshot.routeConfig&&this.snapshot.routeConfig.path||""}')`}},zg=class{snapshot;type=fn.ChildActivationEnd;constructor(e){this.snapshot=e}toString(){return`ChildActivationEnd(path: '${this.snapshot.routeConfig&&this.snapshot.routeConfig.path||""}')`}},Gg=class{snapshot;type=fn.ActivationStart;constructor(e){this.snapshot=e}toString(){return`ActivationStart(path: '${this.snapshot.routeConfig&&this.snapshot.routeConfig.path||""}')`}},jg=class{snapshot;type=fn.ActivationEnd;constructor(e){this.snapshot=e}toString(){return`ActivationEnd(path: '${this.snapshot.routeConfig&&this.snapshot.routeConfig.path||""}')`}};var mc=class{},Bo=class{url;navigationBehaviorOptions;constructor(e,t){this.url=e,this.navigationBehaviorOptions=t}};function oR(n,e){return n.providers&&!n._injector&&(n._injector=Uu(n.providers,e,`Route: ${n.path}`)),n._injector??e}function vi(n){return n.outlet||Ze}function aR(n,e){let t=n.filter(i=>vi(i)===e);return t.push(...n.filter(i=>vi(i)!==e)),t}function Mc(n){if(!n)return null;if(n.routeConfig?._injector)return n.routeConfig._injector;for(let e=n.parent;e;e=e.parent){let t=e.routeConfig;if(t?._loadedInjector)return t._loadedInjector;if(t?._injector)return t._injector}return null}var Wg=class{rootInjector;outlet=null;route=null;children;attachRef=null;get injector(){return Mc(this.route?.snapshot)??this.rootInjector}constructor(e){this.rootInjector=e,this.children=new bc(this.rootInjector)}},bc=(()=>{class n{rootInjector;contexts=new Map;constructor(t){this.rootInjector=t}onChildOutletCreated(t,i){let r=this.getOrCreateContext(t);r.outlet=i,this.contexts.set(t,r)}onChildOutletDestroyed(t){let i=this.getContext(t);i&&(i.outlet=null,i.attachRef=null)}onOutletDeactivated(){let t=this.contexts;return this.contexts=new Map,t}onOutletReAttached(t){this.contexts=t}getOrCreateContext(t){let i=this.getContext(t);return i||(i=new Wg(this.rootInjector),this.contexts.set(t,i)),i}getContext(t){return this.contexts.get(t)||null}static \u0275fac=function(i){return new(i||n)(Ye(ei))};static \u0275prov=Ne({token:n,factory:n.\u0275fac,providedIn:"root"})}return n})(),od=class{_root;constructor(e){this._root=e}get root(){return this._root.value}parent(e){let t=this.pathFromRoot(e);return t.length>1?t[t.length-2]:null}children(e){let t=$g(e,this._root);return t?t.children.map(i=>i.value):[]}firstChild(e){let t=$g(e,this._root);return t&&t.children.length>0?t.children[0].value:null}siblings(e){let t=qg(e,this._root);return t.length<2?[]:t[t.length-2].children.map(r=>r.value).filter(r=>r!==e)}pathFromRoot(e){return qg(e,this._root).map(t=>t.value)}};function $g(n,e){if(n===e.value)return e;for(let t of e.children){let i=$g(n,t);if(i)return i}return null}function qg(n,e){if(n===e.value)return[e];for(let t of e.children){let i=qg(n,t);if(i.length)return i.unshift(e),i}return[]}var zn=class{value;children;constructor(e,t){this.value=e,this.children=t}toString(){return`TreeNode(${this.value})`}};function Ro(n){let e={};return n&&n.children.forEach(t=>e[t.value.outlet]=t),e}var ad=class extends od{snapshot;constructor(e,t){super(e),this.snapshot=t,nv(this,e)}toString(){return this.snapshot.toString()}};function wb(n){let e=cR(n),t=new un([new As("",{})]),i=new un({}),r=new un({}),s=new un({}),o=new un(""),a=new Rs(t,i,s,o,r,Ze,n,e.root);return a.snapshot=e.root,new ad(new zn(a,[]),e)}function cR(n){let e={},t={},i={},r="",s=new Po([],e,i,r,t,Ze,n,null,{});return new ld("",new zn(s,[]))}var Rs=class{urlSubject;paramsSubject;queryParamsSubject;fragmentSubject;dataSubject;outlet;component;snapshot;_futureSnapshot;_routerState;_paramMap;_queryParamMap;title;url;params;queryParams;fragment;data;constructor(e,t,i,r,s,o,a,c){this.urlSubject=e,this.paramsSubject=t,this.queryParamsSubject=i,this.fragmentSubject=r,this.dataSubject=s,this.outlet=o,this.component=a,this._futureSnapshot=c,this.title=this.dataSubject?.pipe(lt(l=>l[xc]))??ze(void 0),this.url=e,this.params=t,this.queryParams=i,this.fragment=r,this.data=s}get routeConfig(){return this._futureSnapshot.routeConfig}get root(){return this._routerState.root}get parent(){return this._routerState.parent(this)}get firstChild(){return this._routerState.firstChild(this)}get children(){return this._routerState.children(this)}get pathFromRoot(){return this._routerState.pathFromRoot(this)}get paramMap(){return this._paramMap??=this.params.pipe(lt(e=>Fo(e))),this._paramMap}get queryParamMap(){return this._queryParamMap??=this.queryParams.pipe(lt(e=>Fo(e))),this._queryParamMap}toString(){return this.snapshot?this.snapshot.toString():`Future(${this._futureSnapshot})`}};function cd(n,e,t="emptyOnly"){let i,{routeConfig:r}=n;return e!==null&&(t==="always"||r?.path===""||!e.component&&!e.routeConfig?.loadComponent)?i={params:le(le({},e.params),n.params),data:le(le({},e.data),n.data),resolve:le(le(le(le({},n.data),e.data),r?.data),n._resolvedData)}:i={params:le({},n.params),data:le({},n.data),resolve:le(le({},n.data),n._resolvedData??{})},r&&Tb(r)&&(i.resolve[xc]=r.title),i}var Po=class{url;params;queryParams;fragment;data;outlet;component;routeConfig;_resolve;_resolvedData;_routerState;_paramMap;_queryParamMap;get title(){return this.data?.[xc]}constructor(e,t,i,r,s,o,a,c,l){this.url=e,this.params=t,this.queryParams=i,this.fragment=r,this.data=s,this.outlet=o,this.component=a,this.routeConfig=c,this._resolve=l}get root(){return this._routerState.root}get parent(){return this._routerState.parent(this)}get firstChild(){return this._routerState.firstChild(this)}get children(){return this._routerState.children(this)}get pathFromRoot(){return this._routerState.pathFromRoot(this)}get paramMap(){return this._paramMap??=Fo(this.params),this._paramMap}get queryParamMap(){return this._queryParamMap??=Fo(this.queryParams),this._queryParamMap}toString(){let e=this.url.map(i=>i.toString()).join("/"),t=this.routeConfig?this.routeConfig.path:"";return`Route(url:'${e}', path:'${t}')`}},ld=class extends od{url;constructor(e,t){super(t),this.url=e,nv(this,t)}toString(){return Cb(this._root)}};function nv(n,e){e.value._routerState=n,e.children.forEach(t=>nv(n,t))}function Cb(n){let e=n.children.length>0?` { ${n.children.map(Cb).join(", ")} } `:"";return`${n.value}${e}`}function Dg(n){if(n.snapshot){let e=n.snapshot,t=n._futureSnapshot;n.snapshot=t,Li(e.queryParams,t.queryParams)||n.queryParamsSubject.next(t.queryParams),e.fragment!==t.fragment&&n.fragmentSubject.next(t.fragment),Li(e.params,t.params)||n.paramsSubject.next(t.params),F1(e.url,t.url)||n.urlSubject.next(t.url),Li(e.data,t.data)||n.dataSubject.next(t.data)}else n.snapshot=n._futureSnapshot,n.dataSubject.next(n._futureSnapshot.data)}function Xg(n,e){let t=Li(n.params,e.params)&&B1(n.url,e.url),i=!n.parent!=!e.parent;return t&&!i&&(!n.parent||Xg(n.parent,e.parent))}function Tb(n){return typeof n.title=="string"||n.title===null}var lR=new Re(""),Db=(()=>{class n{activated=null;get activatedComponentRef(){return this.activated}_activatedRoute=null;name=Ze;activateEvents=new Wt;deactivateEvents=new Wt;attachEvents=new Wt;detachEvents=new Wt;routerOutletData=xx(void 0);parentContexts=ge(bc);location=ge(Fr);changeDetector=ge(Qa);inputBinder=ge(hd,{optional:!0});supportsBindingToComponentInputs=!0;ngOnChanges(t){if(t.name){let{firstChange:i,previousValue:r}=t.name;if(i)return;this.isTrackedInParentContexts(r)&&(this.deactivate(),this.parentContexts.onChildOutletDestroyed(r)),this.initializeOutletWithName()}}ngOnDestroy(){this.isTrackedInParentContexts(this.name)&&this.parentContexts.onChildOutletDestroyed(this.name),this.inputBinder?.unsubscribeFromRouteData(this)}isTrackedInParentContexts(t){return this.parentContexts.getContext(t)?.outlet===this}ngOnInit(){this.initializeOutletWithName()}initializeOutletWithName(){if(this.parentContexts.onChildOutletCreated(this.name,this),this.activated)return;let t=this.parentContexts.getContext(this.name);t?.route&&(t.attachRef?this.attach(t.attachRef,t.route):this.activateWith(t.route,t.injector))}get isActivated(){return!!this.activated}get component(){if(!this.activated)throw new Ce(4012,!1);return this.activated.instance}get activatedRoute(){if(!this.activated)throw new Ce(4012,!1);return this._activatedRoute}get activatedRouteData(){return this._activatedRoute?this._activatedRoute.snapshot.data:{}}detach(){if(!this.activated)throw new Ce(4012,!1);this.location.detach();let t=this.activated;return this.activated=null,this._activatedRoute=null,this.detachEvents.emit(t.instance),t}attach(t,i){this.activated=t,this._activatedRoute=i,this.location.insert(t.hostView),this.inputBinder?.bindActivatedRouteToOutletComponent(this),this.attachEvents.emit(t.instance)}deactivate(){if(this.activated){let t=this.component;this.activated.destroy(),this.activated=null,this._activatedRoute=null,this.deactivateEvents.emit(t)}}activateWith(t,i){if(this.isActivated)throw new Ce(4013,!1);this._activatedRoute=t;let r=this.location,o=t.snapshot.component,a=this.parentContexts.getOrCreateContext(this.name).children,c=new Yg(t,a,r.injector,this.routerOutletData);this.activated=r.createComponent(o,{index:r.length,injector:c,environmentInjector:i}),this.changeDetector.markForCheck(),this.inputBinder?.bindActivatedRouteToOutletComponent(this),this.activateEvents.emit(this.activated.instance)}static \u0275fac=function(i){return new(i||n)};static \u0275dir=xn({type:n,selectors:[["router-outlet"]],inputs:{name:"name",routerOutletData:[1,"routerOutletData"]},outputs:{activateEvents:"activate",deactivateEvents:"deactivate",attachEvents:"attach",detachEvents:"detach"},exportAs:["outlet"],features:[Mo]})}return n})(),Yg=class{route;childContexts;parent;outletData;constructor(e,t,i,r){this.route=e,this.childContexts=t,this.parent=i,this.outletData=r}get(e,t){return e===Rs?this.route:e===bc?this.childContexts:e===lR?this.outletData:this.parent.get(e,t)}},hd=new Re("");var Ab=(()=>{class n{static \u0275fac=function(i){return new(i||n)};static \u0275cmp=_n({type:n,selectors:[["ng-component"]],exportAs:["emptyRouterOutlet"],decls:1,vars:0,template:function(i,r){i&1&&Ie(0,"router-outlet")},dependencies:[Db],encapsulation:2})}return n})();function iv(n){let e=n.children&&n.children.map(iv),t=e?tt(le({},n),{children:e}):le({},n);return!t.component&&!t.loadComponent&&(e||t.loadChildren)&&t.outlet&&t.outlet!==Ze&&(t.component=Ab),t}function uR(n,e,t){let i=gc(n,e._root,t?t._root:void 0);return new ad(i,e)}function gc(n,e,t){if(t&&n.shouldReuseRoute(e.value,t.value.snapshot)){let i=t.value;i._futureSnapshot=e.value;let r=dR(n,e,t);return new zn(i,r)}else{if(n.shouldAttach(e.value)){let s=n.retrieve(e.value);if(s!==null){let o=s.route;return o.value._futureSnapshot=e.value,o.children=e.children.map(a=>gc(n,a)),o}}let i=fR(e.value),r=e.children.map(s=>gc(n,s));return new zn(i,r)}}function dR(n,e,t){return e.children.map(i=>{for(let r of t.children)if(n.shouldReuseRoute(i.value,r.value.snapshot))return gc(n,i,r);return gc(n,i)})}function fR(n){return new Rs(new un(n.url),new un(n.params),new un(n.queryParams),new un(n.fragment),new un(n.data),n.outlet,n.component,n)}var vc=class{redirectTo;navigationBehaviorOptions;constructor(e,t){this.redirectTo=e,this.navigationBehaviorOptions=t}},Ib="ngNavigationCancelingError";function ud(n,e){let{redirectTo:t,navigationBehaviorOptions:i}=ko(e)?{redirectTo:e,navigationBehaviorOptions:void 0}:e,r=Rb(!1,Gn.Redirect);return r.url=t,r.navigationBehaviorOptions=i,r}function Rb(n,e){let t=new Error(`NavigationCancelingError: ${n||""}`);return t[Ib]=!0,t.cancellationCode=e,t}function hR(n){return Nb(n)&&ko(n.url)}function Nb(n){return!!n&&n[Ib]}var pR=(n,e,t,i)=>lt(r=>(new Zg(e,r.targetRouterState,r.currentRouterState,t,i).activate(n),r)),Zg=class{routeReuseStrategy;futureState;currState;forwardEvent;inputBindingEnabled;constructor(e,t,i,r,s){this.routeReuseStrategy=e,this.futureState=t,this.currState=i,this.forwardEvent=r,this.inputBindingEnabled=s}activate(e){let t=this.futureState._root,i=this.currState?this.currState._root:null;this.deactivateChildRoutes(t,i,e),Dg(this.futureState.root),this.activateChildRoutes(t,i,e)}deactivateChildRoutes(e,t,i){let r=Ro(t);e.children.forEach(s=>{let o=s.value.outlet;this.deactivateRoutes(s,r[o],i),delete r[o]}),Object.values(r).forEach(s=>{this.deactivateRouteAndItsChildren(s,i)})}deactivateRoutes(e,t,i){let r=e.value,s=t?t.value:null;if(r===s)if(r.component){let o=i.getContext(r.outlet);o&&this.deactivateChildRoutes(e,t,o.children)}else this.deactivateChildRoutes(e,t,i);else s&&this.deactivateRouteAndItsChildren(t,i)}deactivateRouteAndItsChildren(e,t){e.value.component&&this.routeReuseStrategy.shouldDetach(e.value.snapshot)?this.detachAndStoreRouteSubtree(e,t):this.deactivateRouteAndOutlet(e,t)}detachAndStoreRouteSubtree(e,t){let i=t.getContext(e.value.outlet),r=i&&e.value.component?i.children:t,s=Ro(e);for(let o of Object.values(s))this.deactivateRouteAndItsChildren(o,r);if(i&&i.outlet){let o=i.outlet.detach(),a=i.children.onOutletDeactivated();this.routeReuseStrategy.store(e.value.snapshot,{componentRef:o,route:e,contexts:a})}}deactivateRouteAndOutlet(e,t){let i=t.getContext(e.value.outlet),r=i&&e.value.component?i.children:t,s=Ro(e);for(let o of Object.values(s))this.deactivateRouteAndItsChildren(o,r);i&&(i.outlet&&(i.outlet.deactivate(),i.children.onOutletDeactivated()),i.attachRef=null,i.route=null)}activateChildRoutes(e,t,i){let r=Ro(t);e.children.forEach(s=>{this.activateRoutes(s,r[s.value.outlet],i),this.forwardEvent(new jg(s.value.snapshot))}),e.children.length&&this.forwardEvent(new zg(e.value.snapshot))}activateRoutes(e,t,i){let r=e.value,s=t?t.value:null;if(Dg(r),r===s)if(r.component){let o=i.getOrCreateContext(r.outlet);this.activateChildRoutes(e,t,o.children)}else this.activateChildRoutes(e,t,i);else if(r.component){let o=i.getOrCreateContext(r.outlet);if(this.routeReuseStrategy.shouldAttach(r.snapshot)){let a=this.routeReuseStrategy.retrieve(r.snapshot);this.routeReuseStrategy.store(r.snapshot,null),o.children.onOutletReAttached(a.contexts),o.attachRef=a.componentRef,o.route=a.route.value,o.outlet&&o.outlet.attach(a.componentRef,a.route.value),Dg(a.route.value),this.activateChildRoutes(e,null,o.children)}else o.attachRef=null,o.route=r,o.outlet&&o.outlet.activateWith(r,o.injector),this.activateChildRoutes(e,null,o.children)}else this.activateChildRoutes(e,null,i)}},dd=class{path;route;constructor(e){this.path=e,this.route=this.path[this.path.length-1]}},Oo=class{component;route;constructor(e,t){this.component=e,this.route=t}};function mR(n,e,t){let i=n._root,r=e?e._root:null;return uc(i,r,t,[i.value])}function gR(n){let e=n.routeConfig?n.routeConfig.canActivateChild:null;return!e||e.length===0?null:{node:n,guards:e}}function Ho(n,e){let t=Symbol(),i=e.get(n,t);return i===t?typeof n=="function"&&!v0(n)?n:e.get(n):i}function uc(n,e,t,i,r={canDeactivateChecks:[],canActivateChecks:[]}){let s=Ro(e);return n.children.forEach(o=>{vR(o,s[o.value.outlet],t,i.concat([o.value]),r),delete s[o.value.outlet]}),Object.entries(s).forEach(([o,a])=>fc(a,t.getContext(o),r)),r}function vR(n,e,t,i,r={canDeactivateChecks:[],canActivateChecks:[]}){let s=n.value,o=e?e.value:null,a=t?t.getContext(n.value.outlet):null;if(o&&s.routeConfig===o.routeConfig){let c=yR(o,s,s.routeConfig.runGuardsAndResolvers);c?r.canActivateChecks.push(new dd(i)):(s.data=o.data,s._resolvedData=o._resolvedData),s.component?uc(n,e,a?a.children:null,i,r):uc(n,e,t,i,r),c&&a&&a.outlet&&a.outlet.isActivated&&r.canDeactivateChecks.push(new Oo(a.outlet.component,o))}else o&&fc(e,a,r),r.canActivateChecks.push(new dd(i)),s.component?uc(n,null,a?a.children:null,i,r):uc(n,null,t,i,r);return r}function yR(n,e,t){if(typeof t=="function")return t(n,e);switch(t){case"pathParamsChange":return!Is(n.url,e.url);case"pathParamsOrQueryParamsChange":return!Is(n.url,e.url)||!Li(n.queryParams,e.queryParams);case"always":return!0;case"paramsOrQueryParamsChange":return!Xg(n,e)||!Li(n.queryParams,e.queryParams);case"paramsChange":default:return!Xg(n,e)}}function fc(n,e,t){let i=Ro(n),r=n.value;Object.entries(i).forEach(([s,o])=>{r.component?e?fc(o,e.children.getContext(s),t):fc(o,null,t):fc(o,e,t)}),r.component?e&&e.outlet&&e.outlet.isActivated?t.canDeactivateChecks.push(new Oo(e.outlet.component,r)):t.canDeactivateChecks.push(new Oo(null,r)):t.canDeactivateChecks.push(new Oo(null,r))}function Sc(n){return typeof n=="function"}function _R(n){return typeof n=="boolean"}function xR(n){return n&&Sc(n.canLoad)}function MR(n){return n&&Sc(n.canActivate)}function bR(n){return n&&Sc(n.canActivateChild)}function SR(n){return n&&Sc(n.canDeactivate)}function ER(n){return n&&Sc(n.canMatch)}function Pb(n){return n instanceof Zi||n?.name==="EmptyError"}var Ju=Symbol("INITIAL_VALUE");function Vo(){return ci(n=>Gl(n.map(e=>e.pipe(Ji(1),fp(Ju)))).pipe(lt(e=>{for(let t of e)if(t!==!0){if(t===Ju)return Ju;if(t===!1||wR(t))return t}return!0}),ai(e=>e!==Ju),Ji(1)))}function wR(n){return ko(n)||n instanceof vc}function CR(n,e){return en(t=>{let{targetSnapshot:i,currentSnapshot:r,guards:{canActivateChecks:s,canDeactivateChecks:o}}=t;return o.length===0&&s.length===0?ze(tt(le({},t),{guardsResult:!0})):TR(o,i,r,n).pipe(en(a=>a&&_R(a)?DR(i,s,n,e):ze(a)),lt(a=>tt(le({},t),{guardsResult:a})))})}function TR(n,e,t,i){return Vt(n).pipe(en(r=>PR(r.component,r.route,t,e,i)),Ki(r=>r!==!0,!0))}function DR(n,e,t,i){return Vt(e).pipe(io(r=>no(IR(r.route.parent,i),AR(r.route,i),NR(n,r.path,t),RR(n,r.route,t))),Ki(r=>r!==!0,!0))}function AR(n,e){return n!==null&&e&&e(new Gg(n)),ze(!0)}function IR(n,e){return n!==null&&e&&e(new Hg(n)),ze(!0)}function RR(n,e,t){let i=e.routeConfig?e.routeConfig.canActivate:null;if(!i||i.length===0)return ze(!0);let r=i.map(s=>jl(()=>{let o=Mc(e)??t,a=Ho(s,o),c=MR(a)?a.canActivate(e,n):fi(o,()=>a(e,n));return Vr(c).pipe(Ki())}));return ze(r).pipe(Vo())}function NR(n,e,t){let i=e[e.length-1],s=e.slice(0,e.length-1).reverse().map(o=>gR(o)).filter(o=>o!==null).map(o=>jl(()=>{let a=o.guards.map(c=>{let l=Mc(o.node)??t,u=Ho(c,l),f=bR(u)?u.canActivateChild(i,n):fi(l,()=>u(i,n));return Vr(f).pipe(Ki())});return ze(a).pipe(Vo())}));return ze(s).pipe(Vo())}function PR(n,e,t,i,r){let s=e&&e.routeConfig?e.routeConfig.canDeactivate:null;if(!s||s.length===0)return ze(!0);let o=s.map(a=>{let c=Mc(e)??r,l=Ho(a,c),u=SR(l)?l.canDeactivate(n,e,t,i):fi(c,()=>l(n,e,t,i));return Vr(u).pipe(Ki())});return ze(o).pipe(Vo())}function OR(n,e,t,i){let r=e.canLoad;if(r===void 0||r.length===0)return ze(!0);let s=r.map(o=>{let a=Ho(o,n),c=xR(a)?a.canLoad(e,t):fi(n,()=>a(e,t));return Vr(c)});return ze(s).pipe(Vo(),Ob(i))}function Ob(n){return rp(dn(e=>{if(typeof e!="boolean")throw ud(n,e)}),lt(e=>e===!0))}function FR(n,e,t,i){let r=e.canMatch;if(!r||r.length===0)return ze(!0);let s=r.map(o=>{let a=Ho(o,n),c=ER(a)?a.canMatch(e,t):fi(n,()=>a(e,t));return Vr(c)});return ze(s).pipe(Vo(),Ob(i))}var yc=class{segmentGroup;constructor(e){this.segmentGroup=e||null}},_c=class extends Error{urlTree;constructor(e){super(),this.urlTree=e}};function Io(n){return to(new yc(n))}function LR(n){return to(new Ce(4e3,!1))}function kR(n){return to(Rb(!1,Gn.GuardRejected))}var Jg=class{urlSerializer;urlTree;constructor(e,t){this.urlSerializer=e,this.urlTree=t}lineralizeSegments(e,t){let i=[],r=t.root;for(;;){if(i=i.concat(r.segments),r.numberOfChildren===0)return ze(i);if(r.numberOfChildren>1||!r.children[Ze])return LR(`${e.redirectTo}`);r=r.children[Ze]}}applyRedirectCommands(e,t,i,r,s){if(typeof t!="string"){let a=t,{queryParams:c,fragment:l,routeConfig:u,url:f,outlet:d,params:h,data:g,title:x}=r,m=fi(s,()=>a({params:h,data:g,queryParams:c,fragment:l,routeConfig:u,url:f,outlet:d,title:x}));if(m instanceof fr)throw new _c(m);t=m}let o=this.applyRedirectCreateUrlTree(t,this.urlSerializer.parse(t),e,i);if(t[0]==="/")throw new _c(o);return o}applyRedirectCreateUrlTree(e,t,i,r){let s=this.createSegmentGroup(e,t.root,i,r);return new fr(s,this.createQueryParams(t.queryParams,this.urlTree.queryParams),t.fragment)}createQueryParams(e,t){let i={};return Object.entries(e).forEach(([r,s])=>{if(typeof s=="string"&&s[0]===":"){let a=s.substring(1);i[r]=t[a]}else i[r]=s}),i}createSegmentGroup(e,t,i,r){let s=this.createSegments(e,t.segments,i,r),o={};return Object.entries(t.children).forEach(([a,c])=>{o[a]=this.createSegmentGroup(e,c,i,r)}),new _t(s,o)}createSegments(e,t,i,r){return t.map(s=>s.path[0]===":"?this.findPosParam(e,s,r):this.findOrReturn(s,i))}findPosParam(e,t,i){let r=i[t.path.substring(1)];if(!r)throw new Ce(4001,!1);return r}findOrReturn(e,t){let i=0;for(let r of t){if(r.path===e.path)return t.splice(i),r;i++}return e}},Kg={matched:!1,consumedSegments:[],remainingSegments:[],parameters:{},positionalParamSegments:{}};function UR(n,e,t,i,r){let s=Fb(n,e,t);return s.matched?(i=oR(e,i),FR(i,e,t,r).pipe(lt(o=>o===!0?s:le({},Kg)))):ze(s)}function Fb(n,e,t){if(e.path==="**")return BR(t);if(e.path==="")return e.pathMatch==="full"&&(n.hasChildren()||t.length>0)?le({},Kg):{matched:!0,consumedSegments:[],remainingSegments:t,parameters:{},positionalParamSegments:{}};let r=(e.matcher||O1)(t,n,e);if(!r)return le({},Kg);let s={};Object.entries(r.posParams??{}).forEach(([a,c])=>{s[a]=c.path});let o=r.consumed.length>0?le(le({},s),r.consumed[r.consumed.length-1].parameters):s;return{matched:!0,consumedSegments:r.consumed,remainingSegments:t.slice(r.consumed.length),parameters:o,positionalParamSegments:r.posParams??{}}}function BR(n){return{matched:!0,parameters:n.length>0?fb(n).parameters:{},consumedSegments:n,remainingSegments:[],positionalParamSegments:{}}}function cb(n,e,t,i){return t.length>0&&zR(n,t,i)?{segmentGroup:new _t(e,HR(i,new _t(t,n.children))),slicedSegments:[]}:t.length===0&&GR(n,t,i)?{segmentGroup:new _t(n.segments,VR(n,t,i,n.children)),slicedSegments:t}:{segmentGroup:new _t(n.segments,n.children),slicedSegments:t}}function VR(n,e,t,i){let r={};for(let s of t)if(pd(n,e,s)&&!i[vi(s)]){let o=new _t([],{});r[vi(s)]=o}return le(le({},i),r)}function HR(n,e){let t={};t[Ze]=e;for(let i of n)if(i.path===""&&vi(i)!==Ze){let r=new _t([],{});t[vi(i)]=r}return t}function zR(n,e,t){return t.some(i=>pd(n,e,i)&&vi(i)!==Ze)}function GR(n,e,t){return t.some(i=>pd(n,e,i))}function pd(n,e,t){return(n.hasChildren()||e.length>0)&&t.pathMatch==="full"?!1:t.path===""}function jR(n,e,t){return e.length===0&&!n.children[t]}var Qg=class{};function WR(n,e,t,i,r,s,o="emptyOnly"){return new ev(n,e,t,i,r,o,s).recognize()}var $R=31,ev=class{injector;configLoader;rootComponentType;config;urlTree;paramsInheritanceStrategy;urlSerializer;applyRedirects;absoluteRedirectCount=0;allowRedirects=!0;constructor(e,t,i,r,s,o,a){this.injector=e,this.configLoader=t,this.rootComponentType=i,this.config=r,this.urlTree=s,this.paramsInheritanceStrategy=o,this.urlSerializer=a,this.applyRedirects=new Jg(this.urlSerializer,this.urlTree)}noMatchError(e){return new Ce(4002,`'${e.segmentGroup}'`)}recognize(){let e=cb(this.urlTree.root,[],[],this.config).segmentGroup;return this.match(e).pipe(lt(({children:t,rootSnapshot:i})=>{let r=new zn(i,t),s=new ld("",r),o=Q1(i,[],this.urlTree.queryParams,this.urlTree.fragment);return o.queryParams=this.urlTree.queryParams,s.url=this.urlSerializer.serialize(o),{state:s,tree:o}}))}match(e){let t=new Po([],Object.freeze({}),Object.freeze(le({},this.urlTree.queryParams)),this.urlTree.fragment,Object.freeze({}),Ze,this.rootComponentType,null,{});return this.processSegmentGroup(this.injector,this.config,e,Ze,t).pipe(lt(i=>({children:i,rootSnapshot:t})),Ar(i=>{if(i instanceof _c)return this.urlTree=i.urlTree,this.match(i.urlTree.root);throw i instanceof yc?this.noMatchError(i):i}))}processSegmentGroup(e,t,i,r,s){return i.segments.length===0&&i.hasChildren()?this.processChildren(e,t,i,s):this.processSegment(e,t,i,i.segments,r,!0,s).pipe(lt(o=>o instanceof zn?[o]:[]))}processChildren(e,t,i,r){let s=[];for(let o of Object.keys(i.children))o==="primary"?s.unshift(o):s.push(o);return Vt(s).pipe(io(o=>{let a=i.children[o],c=aR(t,o);return this.processSegmentGroup(e,c,a,o,r)}),dp((o,a)=>(o.push(...a),o)),Ir(null),up(),en(o=>{if(o===null)return Io(i);let a=Lb(o);return qR(a),ze(a)}))}processSegment(e,t,i,r,s,o,a){return Vt(t).pipe(io(c=>this.processSegmentAgainstRoute(c._injector??e,t,c,i,r,s,o,a).pipe(Ar(l=>{if(l instanceof yc)return ze(null);throw l}))),Ki(c=>!!c),Ar(c=>{if(Pb(c))return jR(i,r,s)?ze(new Qg):Io(i);throw c}))}processSegmentAgainstRoute(e,t,i,r,s,o,a,c){return vi(i)!==o&&(o===Ze||!pd(r,s,i))?Io(r):i.redirectTo===void 0?this.matchSegmentAgainstRoute(e,r,i,s,o,c):this.allowRedirects&&a?this.expandSegmentAgainstRouteUsingRedirect(e,r,t,i,s,o,c):Io(r)}expandSegmentAgainstRouteUsingRedirect(e,t,i,r,s,o,a){let{matched:c,parameters:l,consumedSegments:u,positionalParamSegments:f,remainingSegments:d}=Fb(t,r,s);if(!c)return Io(t);typeof r.redirectTo=="string"&&r.redirectTo[0]==="/"&&(this.absoluteRedirectCount++,this.absoluteRedirectCount>$R&&(this.allowRedirects=!1));let h=new Po(s,l,Object.freeze(le({},this.urlTree.queryParams)),this.urlTree.fragment,lb(r),vi(r),r.component??r._loadedComponent??null,r,ub(r)),g=cd(h,a,this.paramsInheritanceStrategy);h.params=Object.freeze(g.params),h.data=Object.freeze(g.data);let x=this.applyRedirects.applyRedirectCommands(u,r.redirectTo,f,h,e);return this.applyRedirects.lineralizeSegments(r,x).pipe(en(m=>this.processSegment(e,i,t,m.concat(d),o,!1,a)))}matchSegmentAgainstRoute(e,t,i,r,s,o){let a=UR(t,i,r,e,this.urlSerializer);return i.path==="**"&&(t.children={}),a.pipe(ci(c=>c.matched?(e=i._injector??e,this.getChildConfig(e,i,r).pipe(ci(({routes:l})=>{let u=i._loadedInjector??e,{parameters:f,consumedSegments:d,remainingSegments:h}=c,g=new Po(d,f,Object.freeze(le({},this.urlTree.queryParams)),this.urlTree.fragment,lb(i),vi(i),i.component??i._loadedComponent??null,i,ub(i)),x=cd(g,o,this.paramsInheritanceStrategy);g.params=Object.freeze(x.params),g.data=Object.freeze(x.data);let{segmentGroup:m,slicedSegments:p}=cb(t,d,h,l);if(p.length===0&&m.hasChildren())return this.processChildren(u,l,m,g).pipe(lt(w=>new zn(g,w)));if(l.length===0&&p.length===0)return ze(new zn(g,[]));let b=vi(i)===s;return this.processSegment(u,l,m,p,b?Ze:s,!0,g).pipe(lt(w=>new zn(g,w instanceof zn?[w]:[])))}))):Io(t)))}getChildConfig(e,t,i){return t.children?ze({routes:t.children,injector:e}):t.loadChildren?t._loadedRoutes!==void 0?ze({routes:t._loadedRoutes,injector:t._loadedInjector}):OR(e,t,i,this.urlSerializer).pipe(en(r=>r?this.configLoader.loadChildren(e,t).pipe(dn(s=>{t._loadedRoutes=s.routes,t._loadedInjector=s.injector})):kR(t))):ze({routes:[],injector:e})}};function qR(n){n.sort((e,t)=>e.value.outlet===Ze?-1:t.value.outlet===Ze?1:e.value.outlet.localeCompare(t.value.outlet))}function XR(n){let e=n.value.routeConfig;return e&&e.path===""}function Lb(n){let e=[],t=new Set;for(let i of n){if(!XR(i)){e.push(i);continue}let r=e.find(s=>i.value.routeConfig===s.value.routeConfig);r!==void 0?(r.children.push(...i.children),t.add(r)):e.push(i)}for(let i of t){let r=Lb(i.children);e.push(new zn(i.value,r))}return e.filter(i=>!t.has(i))}function lb(n){return n.data||{}}function ub(n){return n.resolve||{}}function YR(n,e,t,i,r,s){return en(o=>WR(n,e,t,i,o.extractedUrl,r,s).pipe(lt(({state:a,tree:c})=>tt(le({},o),{targetSnapshot:a,urlAfterRedirects:c}))))}function ZR(n,e){return en(t=>{let{targetSnapshot:i,guards:{canActivateChecks:r}}=t;if(!r.length)return ze(t);let s=new Set(r.map(c=>c.route)),o=new Set;for(let c of s)if(!o.has(c))for(let l of kb(c))o.add(l);let a=0;return Vt(o).pipe(io(c=>s.has(c)?JR(c,i,n,e):(c.data=cd(c,c.parent,n).resolve,ze(void 0))),dn(()=>a++),ro(1),en(c=>a===o.size?ze(t):In))})}function kb(n){let e=n.children.map(t=>kb(t)).flat();return[n,...e]}function JR(n,e,t,i){let r=n.routeConfig,s=n._resolve;return r?.title!==void 0&&!Tb(r)&&(s[xc]=r.title),KR(s,n,e,i).pipe(lt(o=>(n._resolvedData=o,n.data=cd(n,n.parent,t).resolve,null)))}function KR(n,e,t,i){let r=Rg(n);if(r.length===0)return ze({});let s={};return Vt(r).pipe(en(o=>QR(n[o],e,t,i).pipe(Ki(),dn(a=>{if(a instanceof vc)throw ud(new Lo,a);s[o]=a}))),ro(1),lt(()=>s),Ar(o=>Pb(o)?In:to(o)))}function QR(n,e,t,i){let r=Mc(e)??i,s=Ho(n,r),o=s.resolve?s.resolve(e,t):fi(r,()=>s(e,t));return Vr(o)}function Ag(n){return ci(e=>{let t=n(e);return t?Vt(t).pipe(lt(()=>e)):ze(e)})}var Ub=(()=>{class n{buildTitle(t){let i,r=t.root;for(;r!==void 0;)i=this.getResolvedTitleForRoute(r)??i,r=r.children.find(s=>s.outlet===Ze);return i}getResolvedTitleForRoute(t){return t.data[xc]}static \u0275fac=function(i){return new(i||n)};static \u0275prov=Ne({token:n,factory:()=>ge(eN),providedIn:"root"})}return n})(),eN=(()=>{class n extends Ub{title;constructor(t){super(),this.title=t}updateTitle(t){let i=this.buildTitle(t);i!==void 0&&this.title.setTitle(i)}static \u0275fac=function(i){return new(i||n)(Ye(ib))};static \u0275prov=Ne({token:n,factory:n.\u0275fac,providedIn:"root"})}return n})(),md=new Re("",{providedIn:"root",factory:()=>({})}),gd=new Re(""),Bb=(()=>{class n{componentLoaders=new WeakMap;childrenLoaders=new WeakMap;onLoadStartListener;onLoadEndListener;compiler=ge(OM);loadComponent(t){if(this.componentLoaders.get(t))return this.componentLoaders.get(t);if(t._loadedComponent)return ze(t._loadedComponent);this.onLoadStartListener&&this.onLoadStartListener(t);let i=Vr(t.loadComponent()).pipe(lt(Vb),dn(s=>{this.onLoadEndListener&&this.onLoadEndListener(t),t._loadedComponent=s}),Ra(()=>{this.componentLoaders.delete(t)})),r=new eo(i,()=>new qt).pipe(Qs());return this.componentLoaders.set(t,r),r}loadChildren(t,i){if(this.childrenLoaders.get(i))return this.childrenLoaders.get(i);if(i._loadedRoutes)return ze({routes:i._loadedRoutes,injector:i._loadedInjector});this.onLoadStartListener&&this.onLoadStartListener(i);let s=tN(i,this.compiler,t,this.onLoadEndListener).pipe(Ra(()=>{this.childrenLoaders.delete(i)})),o=new eo(s,()=>new qt).pipe(Qs());return this.childrenLoaders.set(i,o),o}static \u0275fac=function(i){return new(i||n)};static \u0275prov=Ne({token:n,factory:n.\u0275fac,providedIn:"root"})}return n})();function tN(n,e,t,i){return Vr(n.loadChildren()).pipe(lt(Vb),en(r=>r instanceof lg||Array.isArray(r)?ze(r):Vt(e.compileModuleAsync(r))),lt(r=>{i&&i(n);let s,o,a=!1;return Array.isArray(r)?(o=r,a=!0):(s=r.create(t).injector,o=s.get(gd,[],{optional:!0,self:!0}).flat()),{routes:o.map(iv),injector:s}}))}function nN(n){return n&&typeof n=="object"&&"default"in n}function Vb(n){return nN(n)?n.default:n}var rv=(()=>{class n{static \u0275fac=function(i){return new(i||n)};static \u0275prov=Ne({token:n,factory:()=>ge(iN),providedIn:"root"})}return n})(),iN=(()=>{class n{shouldProcessUrl(t){return!0}extract(t){return t}merge(t,i){return t}static \u0275fac=function(i){return new(i||n)};static \u0275prov=Ne({token:n,factory:n.\u0275fac,providedIn:"root"})}return n})(),Hb=new Re("");var zb=new Re(""),Gb=(()=>{class n{currentNavigation=null;currentTransition=null;lastSuccessfulNavigation=null;events=new qt;transitionAbortSubject=new qt;configLoader=ge(Bb);environmentInjector=ge(ei);destroyRef=ge(Nu);urlSerializer=ge(fd);rootContexts=ge(bc);location=ge(Ao);inputBindingEnabled=ge(hd,{optional:!0})!==null;titleStrategy=ge(Ub);options=ge(md,{optional:!0})||{};paramsInheritanceStrategy=this.options.paramsInheritanceStrategy||"emptyOnly";urlHandlingStrategy=ge(rv);createViewTransition=ge(Hb,{optional:!0});navigationErrorHandler=ge(zb,{optional:!0});navigationId=0;get hasRequestedNavigation(){return this.navigationId!==0}transitions;afterPreactivation=()=>ze(void 0);rootComponentType=null;destroyed=!1;constructor(){let t=r=>this.events.next(new Bg(r)),i=r=>this.events.next(new Vg(r));this.configLoader.onLoadEndListener=i,this.configLoader.onLoadStartListener=t,this.destroyRef.onDestroy(()=>{this.destroyed=!0})}complete(){this.transitions?.complete()}handleNavigationRequest(t){let i=++this.navigationId;this.transitions?.next(tt(le({},t),{extractedUrl:this.urlHandlingStrategy.extract(t.rawUrl),targetSnapshot:null,targetRouterState:null,guards:{canActivateChecks:[],canDeactivateChecks:[]},guardsResult:null,id:i}))}setupNavigations(t){return this.transitions=new un(null),this.transitions.pipe(ai(i=>i!==null),ci(i=>{let r=!1,s=!1;return ze(i).pipe(ci(o=>{if(this.navigationId>i.id)return this.cancelNavigationTransition(i,"",Gn.SupersededByNewNavigation),In;this.currentTransition=i,this.currentNavigation={id:o.id,initialUrl:o.rawUrl,extractedUrl:o.extractedUrl,targetBrowserUrl:typeof o.extras.browserUrl=="string"?this.urlSerializer.parse(o.extras.browserUrl):o.extras.browserUrl,trigger:o.source,extras:o.extras,previousNavigation:this.lastSuccessfulNavigation?tt(le({},this.lastSuccessfulNavigation),{previousNavigation:null}):null};let a=!t.navigated||this.isUpdatingInternalState()||this.isUpdatedBrowserUrl(),c=o.extras.onSameUrlNavigation??t.onSameUrlNavigation;if(!a&&c!=="reload"){let l="";return this.events.next(new Br(o.id,this.urlSerializer.serialize(o.rawUrl),l,rd.IgnoredSameUrlNavigation)),o.resolve(!1),In}if(this.urlHandlingStrategy.shouldProcessUrl(o.rawUrl))return ze(o).pipe(ci(l=>(this.events.next(new Uo(l.id,this.urlSerializer.serialize(l.extractedUrl),l.source,l.restoredState)),l.id!==this.navigationId?In:Promise.resolve(l))),YR(this.environmentInjector,this.configLoader,this.rootComponentType,t.config,this.urlSerializer,this.paramsInheritanceStrategy),dn(l=>{i.targetSnapshot=l.targetSnapshot,i.urlAfterRedirects=l.urlAfterRedirects,this.currentNavigation=tt(le({},this.currentNavigation),{finalUrl:l.urlAfterRedirects});let u=new sd(l.id,this.urlSerializer.serialize(l.extractedUrl),this.urlSerializer.serialize(l.urlAfterRedirects),l.targetSnapshot);this.events.next(u)}));if(a&&this.urlHandlingStrategy.shouldProcessUrl(o.currentRawUrl)){let{id:l,extractedUrl:u,source:f,restoredState:d,extras:h}=o,g=new Uo(l,this.urlSerializer.serialize(u),f,d);this.events.next(g);let x=wb(this.rootComponentType).snapshot;return this.currentTransition=i=tt(le({},o),{targetSnapshot:x,urlAfterRedirects:u,extras:tt(le({},h),{skipLocationChange:!1,replaceUrl:!1})}),this.currentNavigation.finalUrl=u,ze(i)}else{let l="";return this.events.next(new Br(o.id,this.urlSerializer.serialize(o.extractedUrl),l,rd.IgnoredByUrlHandlingStrategy)),o.resolve(!1),In}}),dn(o=>{let a=new Fg(o.id,this.urlSerializer.serialize(o.extractedUrl),this.urlSerializer.serialize(o.urlAfterRedirects),o.targetSnapshot);this.events.next(a)}),lt(o=>(this.currentTransition=i=tt(le({},o),{guards:mR(o.targetSnapshot,o.currentSnapshot,this.rootContexts)}),i)),CR(this.environmentInjector,o=>this.events.next(o)),dn(o=>{if(i.guardsResult=o.guardsResult,o.guardsResult&&typeof o.guardsResult!="boolean")throw ud(this.urlSerializer,o.guardsResult);let a=new Lg(o.id,this.urlSerializer.serialize(o.extractedUrl),this.urlSerializer.serialize(o.urlAfterRedirects),o.targetSnapshot,!!o.guardsResult);this.events.next(a)}),ai(o=>o.guardsResult?!0:(this.cancelNavigationTransition(o,"",Gn.GuardRejected),!1)),Ag(o=>{if(o.guards.canActivateChecks.length!==0)return ze(o).pipe(dn(a=>{let c=new kg(a.id,this.urlSerializer.serialize(a.extractedUrl),this.urlSerializer.serialize(a.urlAfterRedirects),a.targetSnapshot);this.events.next(c)}),ci(a=>{let c=!1;return ze(a).pipe(ZR(this.paramsInheritanceStrategy,this.environmentInjector),dn({next:()=>c=!0,complete:()=>{c||this.cancelNavigationTransition(a,"",Gn.NoDataFromResolver)}}))}),dn(a=>{let c=new Ug(a.id,this.urlSerializer.serialize(a.extractedUrl),this.urlSerializer.serialize(a.urlAfterRedirects),a.targetSnapshot);this.events.next(c)}))}),Ag(o=>{let a=c=>{let l=[];c.routeConfig?.loadComponent&&!c.routeConfig._loadedComponent&&l.push(this.configLoader.loadComponent(c.routeConfig).pipe(dn(u=>{c.component=u}),lt(()=>{})));for(let u of c.children)l.push(...a(u));return l};return Gl(a(o.targetSnapshot.root)).pipe(Ir(null),Ji(1))}),Ag(()=>this.afterPreactivation()),ci(()=>{let{currentSnapshot:o,targetSnapshot:a}=i,c=this.createViewTransition?.(this.environmentInjector,o.root,a.root);return c?Vt(c).pipe(lt(()=>i)):ze(i)}),lt(o=>{let a=uR(t.routeReuseStrategy,o.targetSnapshot,o.currentRouterState);return this.currentTransition=i=tt(le({},o),{targetRouterState:a}),this.currentNavigation.targetRouterState=a,i}),dn(()=>{this.events.next(new mc)}),pR(this.rootContexts,t.routeReuseStrategy,o=>this.events.next(o),this.inputBindingEnabled),Ji(1),dn({next:o=>{r=!0,this.lastSuccessfulNavigation=this.currentNavigation,this.events.next(new Ur(o.id,this.urlSerializer.serialize(o.extractedUrl),this.urlSerializer.serialize(o.urlAfterRedirects))),this.titleStrategy?.updateTitle(o.targetRouterState.snapshot),o.resolve(!0)},complete:()=>{r=!0}}),hp(this.transitionAbortSubject.pipe(dn(o=>{throw o}))),Ra(()=>{!r&&!s&&this.cancelNavigationTransition(i,"",Gn.SupersededByNewNavigation),this.currentTransition?.id===i.id&&(this.currentNavigation=null,this.currentTransition=null)}),Ar(o=>{if(this.destroyed)return i.resolve(!1),In;if(s=!0,Nb(o))this.events.next(new dr(i.id,this.urlSerializer.serialize(i.extractedUrl),o.message,o.cancellationCode)),hR(o)?this.events.next(new Bo(o.url,o.navigationBehaviorOptions)):i.resolve(!1);else{let a=new pc(i.id,this.urlSerializer.serialize(i.extractedUrl),o,i.targetSnapshot??void 0);try{let c=fi(this.environmentInjector,()=>this.navigationErrorHandler?.(a));if(c instanceof vc){let{message:l,cancellationCode:u}=ud(this.urlSerializer,c);this.events.next(new dr(i.id,this.urlSerializer.serialize(i.extractedUrl),l,u)),this.events.next(new Bo(c.redirectTo,c.navigationBehaviorOptions))}else throw this.events.next(a),o}catch(c){this.options.resolveNavigationPromiseOnError?i.resolve(!1):i.reject(c)}}return In}))}))}cancelNavigationTransition(t,i,r){let s=new dr(t.id,this.urlSerializer.serialize(t.extractedUrl),i,r);this.events.next(s),t.resolve(!1)}isUpdatingInternalState(){return this.currentTransition?.extractedUrl.toString()!==this.currentTransition?.currentUrlTree.toString()}isUpdatedBrowserUrl(){let t=this.urlHandlingStrategy.extract(this.urlSerializer.parse(this.location.path(!0))),i=this.currentNavigation?.targetBrowserUrl??this.currentNavigation?.extractedUrl;return t.toString()!==i?.toString()&&!this.currentNavigation?.extras.skipLocationChange}static \u0275fac=function(i){return new(i||n)};static \u0275prov=Ne({token:n,factory:n.\u0275fac,providedIn:"root"})}return n})();function rN(n){return n!==td}var sN=(()=>{class n{static \u0275fac=function(i){return new(i||n)};static \u0275prov=Ne({token:n,factory:()=>ge(oN),providedIn:"root"})}return n})(),tv=class{shouldDetach(e){return!1}store(e,t){}shouldAttach(e){return!1}retrieve(e){return null}shouldReuseRoute(e,t){return e.routeConfig===t.routeConfig}},oN=(()=>{class n extends tv{static \u0275fac=(()=>{let t;return function(r){return(t||(t=bo(n)))(r||n)}})();static \u0275prov=Ne({token:n,factory:n.\u0275fac,providedIn:"root"})}return n})(),jb=(()=>{class n{urlSerializer=ge(fd);options=ge(md,{optional:!0})||{};canceledNavigationResolution=this.options.canceledNavigationResolution||"replace";location=ge(Ao);urlHandlingStrategy=ge(rv);urlUpdateStrategy=this.options.urlUpdateStrategy||"deferred";currentUrlTree=new fr;getCurrentUrlTree(){return this.currentUrlTree}rawUrlTree=this.currentUrlTree;getRawUrlTree(){return this.rawUrlTree}createBrowserPath({finalUrl:t,initialUrl:i,targetBrowserUrl:r}){let s=t!==void 0?this.urlHandlingStrategy.merge(t,i):i,o=r??s;return o instanceof fr?this.urlSerializer.serialize(o):o}commitTransition({targetRouterState:t,finalUrl:i,initialUrl:r}){i&&t?(this.currentUrlTree=i,this.rawUrlTree=this.urlHandlingStrategy.merge(i,r),this.routerState=t):this.rawUrlTree=r}routerState=wb(null);getRouterState(){return this.routerState}stateMemento=this.createStateMemento();updateStateMemento(){this.stateMemento=this.createStateMemento()}createStateMemento(){return{rawUrlTree:this.rawUrlTree,currentUrlTree:this.currentUrlTree,routerState:this.routerState}}resetInternalState({finalUrl:t}){this.routerState=this.stateMemento.routerState,this.currentUrlTree=this.stateMemento.currentUrlTree,this.rawUrlTree=this.urlHandlingStrategy.merge(this.currentUrlTree,t??this.rawUrlTree)}static \u0275fac=function(i){return new(i||n)};static \u0275prov=Ne({token:n,factory:()=>ge(aN),providedIn:"root"})}return n})(),aN=(()=>{class n extends jb{currentPageId=0;lastSuccessfulId=-1;restoredState(){return this.location.getState()}get browserPageId(){return this.canceledNavigationResolution!=="computed"?this.currentPageId:this.restoredState()?.\u0275routerPageId??this.currentPageId}registerNonRouterCurrentEntryChangeListener(t){return this.location.subscribe(i=>{i.type==="popstate"&&setTimeout(()=>{t(i.url,i.state,"popstate")})})}handleRouterEvent(t,i){t instanceof Uo?this.updateStateMemento():t instanceof Br?this.commitTransition(i):t instanceof sd?this.urlUpdateStrategy==="eager"&&(i.extras.skipLocationChange||this.setBrowserUrl(this.createBrowserPath(i),i)):t instanceof mc?(this.commitTransition(i),this.urlUpdateStrategy==="deferred"&&!i.extras.skipLocationChange&&this.setBrowserUrl(this.createBrowserPath(i),i)):t instanceof dr&&(t.code===Gn.GuardRejected||t.code===Gn.NoDataFromResolver)?this.restoreHistory(i):t instanceof pc?this.restoreHistory(i,!0):t instanceof Ur&&(this.lastSuccessfulId=t.id,this.currentPageId=this.browserPageId)}setBrowserUrl(t,{extras:i,id:r}){let{replaceUrl:s,state:o}=i;if(this.location.isCurrentPathEqualTo(t)||s){let a=this.browserPageId,c=le(le({},o),this.generateNgRouterState(r,a));this.location.replaceState(t,"",c)}else{let a=le(le({},o),this.generateNgRouterState(r,this.browserPageId+1));this.location.go(t,"",a)}}restoreHistory(t,i=!1){if(this.canceledNavigationResolution==="computed"){let r=this.browserPageId,s=this.currentPageId-r;s!==0?this.location.historyGo(s):this.getCurrentUrlTree()===t.finalUrl&&s===0&&(this.resetInternalState(t),this.resetUrlToCurrentUrlTree())}else this.canceledNavigationResolution==="replace"&&(i&&this.resetInternalState(t),this.resetUrlToCurrentUrlTree())}resetUrlToCurrentUrlTree(){this.location.replaceState(this.urlSerializer.serialize(this.getRawUrlTree()),"",this.generateNgRouterState(this.lastSuccessfulId,this.currentPageId))}generateNgRouterState(t,i){return this.canceledNavigationResolution==="computed"?{navigationId:t,\u0275routerPageId:i}:{navigationId:t}}static \u0275fac=(()=>{let t;return function(r){return(t||(t=bo(n)))(r||n)}})();static \u0275prov=Ne({token:n,factory:n.\u0275fac,providedIn:"root"})}return n})();function Wb(n,e){n.events.pipe(ai(t=>t instanceof Ur||t instanceof dr||t instanceof pc||t instanceof Br),lt(t=>t instanceof Ur||t instanceof Br?0:(t instanceof dr?t.code===Gn.Redirect||t.code===Gn.SupersededByNewNavigation:!1)?2:1),ai(t=>t!==2),Ji(1)).subscribe(()=>{e()})}var cN={paths:"exact",fragment:"ignored",matrixParams:"ignored",queryParams:"exact"},lN={paths:"subset",fragment:"ignored",matrixParams:"ignored",queryParams:"subset"},sv=(()=>{class n{get currentUrlTree(){return this.stateManager.getCurrentUrlTree()}get rawUrlTree(){return this.stateManager.getRawUrlTree()}disposed=!1;nonRouterCurrentEntryChangeSubscription;console=ge(yM);stateManager=ge(jb);options=ge(md,{optional:!0})||{};pendingTasks=ge(So);urlUpdateStrategy=this.options.urlUpdateStrategy||"deferred";navigationTransitions=ge(Gb);urlSerializer=ge(fd);location=ge(Ao);urlHandlingStrategy=ge(rv);_events=new qt;get events(){return this._events}get routerState(){return this.stateManager.getRouterState()}navigated=!1;routeReuseStrategy=ge(sN);onSameUrlNavigation=this.options.onSameUrlNavigation||"ignore";config=ge(gd,{optional:!0})?.flat()??[];componentInputBindingEnabled=!!ge(hd,{optional:!0});constructor(){this.resetConfig(this.config),this.navigationTransitions.setupNavigations(this).subscribe({error:t=>{this.console.warn(t)}}),this.subscribeToNavigationEvents()}eventsSubscription=new $t;subscribeToNavigationEvents(){let t=this.navigationTransitions.events.subscribe(i=>{try{let r=this.navigationTransitions.currentTransition,s=this.navigationTransitions.currentNavigation;if(r!==null&&s!==null){if(this.stateManager.handleRouterEvent(i,s),i instanceof dr&&i.code!==Gn.Redirect&&i.code!==Gn.SupersededByNewNavigation)this.navigated=!0;else if(i instanceof Ur)this.navigated=!0;else if(i instanceof Bo){let o=i.navigationBehaviorOptions,a=this.urlHandlingStrategy.merge(i.url,r.currentRawUrl),c=le({browserUrl:r.extras.browserUrl,info:r.extras.info,skipLocationChange:r.extras.skipLocationChange,replaceUrl:r.extras.replaceUrl||this.urlUpdateStrategy==="eager"||rN(r.source)},o);this.scheduleNavigation(a,td,null,c,{resolve:r.resolve,reject:r.reject,promise:r.promise})}}dN(i)&&this._events.next(i)}catch(r){this.navigationTransitions.transitionAbortSubject.next(r)}});this.eventsSubscription.add(t)}resetRootComponentType(t){this.routerState.root.component=t,this.navigationTransitions.rootComponentType=t}initialNavigation(){this.setUpLocationChangeListener(),this.navigationTransitions.hasRequestedNavigation||this.navigateToSyncWithBrowser(this.location.path(!0),td,this.stateManager.restoredState())}setUpLocationChangeListener(){this.nonRouterCurrentEntryChangeSubscription??=this.stateManager.registerNonRouterCurrentEntryChangeListener((t,i,r)=>{this.navigateToSyncWithBrowser(t,r,i)})}navigateToSyncWithBrowser(t,i,r){let s={replaceUrl:!0},o=r?.navigationId?r:null;if(r){let c=le({},r);delete c.navigationId,delete c.\u0275routerPageId,Object.keys(c).length!==0&&(s.state=c)}let a=this.parseUrl(t);this.scheduleNavigation(a,i,o,s)}get url(){return this.serializeUrl(this.currentUrlTree)}getCurrentNavigation(){return this.navigationTransitions.currentNavigation}get lastSuccessfulNavigation(){return this.navigationTransitions.lastSuccessfulNavigation}resetConfig(t){this.config=t.map(iv),this.navigated=!1}ngOnDestroy(){this.dispose()}dispose(){this._events.unsubscribe(),this.navigationTransitions.complete(),this.nonRouterCurrentEntryChangeSubscription&&(this.nonRouterCurrentEntryChangeSubscription.unsubscribe(),this.nonRouterCurrentEntryChangeSubscription=void 0),this.disposed=!0,this.eventsSubscription.unsubscribe()}createUrlTree(t,i={}){let{relativeTo:r,queryParams:s,fragment:o,queryParamsHandling:a,preserveFragment:c}=i,l=c?this.currentUrlTree.fragment:o,u=null;switch(a??this.options.defaultQueryParamsHandling){case"merge":u=le(le({},this.currentUrlTree.queryParams),s);break;case"preserve":u=this.currentUrlTree.queryParams;break;default:u=s||null}u!==null&&(u=this.removeEmptyProps(u));let f;try{let d=r?r.snapshot:this.routerState.snapshot.root;f=Mb(d)}catch{(typeof t[0]!="string"||t[0][0]!=="/")&&(t=[]),f=this.currentUrlTree.root}return bb(f,t,u,l??null)}navigateByUrl(t,i={skipLocationChange:!1}){let r=ko(t)?t:this.parseUrl(t),s=this.urlHandlingStrategy.merge(r,this.rawUrlTree);return this.scheduleNavigation(s,td,null,i)}navigate(t,i={skipLocationChange:!1}){return uN(t),this.navigateByUrl(this.createUrlTree(t,i),i)}serializeUrl(t){return this.urlSerializer.serialize(t)}parseUrl(t){try{return this.urlSerializer.parse(t)}catch{return this.urlSerializer.parse("/")}}isActive(t,i){let r;if(i===!0?r=le({},cN):i===!1?r=le({},lN):r=i,ko(t))return rb(this.currentUrlTree,t,r);let s=this.parseUrl(t);return rb(this.currentUrlTree,s,r)}removeEmptyProps(t){return Object.entries(t).reduce((i,[r,s])=>(s!=null&&(i[r]=s),i),{})}scheduleNavigation(t,i,r,s,o){if(this.disposed)return Promise.resolve(!1);let a,c,l;o?(a=o.resolve,c=o.reject,l=o.promise):l=new Promise((f,d)=>{a=f,c=d});let u=this.pendingTasks.add();return Wb(this,()=>{queueMicrotask(()=>this.pendingTasks.remove(u))}),this.navigationTransitions.handleNavigationRequest({source:i,restoredState:r,currentUrlTree:this.currentUrlTree,currentRawUrl:this.currentUrlTree,rawUrl:t,extras:s,resolve:a,reject:c,promise:l,currentSnapshot:this.routerState.snapshot,currentRouterState:this.routerState}),l.catch(f=>Promise.reject(f))}static \u0275fac=function(i){return new(i||n)};static \u0275prov=Ne({token:n,factory:n.\u0275fac,providedIn:"root"})}return n})();function uN(n){for(let e=0;e<n.length;e++)if(n[e]==null)throw new Ce(4008,!1)}function dN(n){return!(n instanceof mc)&&!(n instanceof Bo)}var fN=new Re("");function ov(n,...e){return Cm([{provide:gd,multi:!0,useValue:n},[],{provide:Rs,useFactory:hN,deps:[sv]},{provide:ug,multi:!0,useFactory:pN},e.map(t=>t.\u0275providers)])}function hN(n){return n.routerState.root}function pN(){let n=ge(nr);return e=>{let t=n.get(xs);if(e!==t.components[0])return;let i=n.get(sv),r=n.get(mN);n.get(gN)===1&&i.initialNavigation(),n.get(vN,null,Xe.Optional)?.setUpPreloading(),n.get(fN,null,Xe.Optional)?.init(),i.resetRootComponentType(t.componentTypes[0]),r.closed||(r.next(),r.complete(),r.unsubscribe())}}var mN=new Re("",{factory:()=>new qt}),gN=new Re("",{providedIn:"root",factory:()=>1});var vN=new Re("");var $b=[];var qb={providers:[LM({eventCoalescing:!0}),ov($b)]};function _N(n,e){if(n&1){let t=Fi();q(0,"div",9),ht("click",function(){pi(t);let r=lr();return mi(r.closeMenu())}),Y()}}var vd=class n{isDarkMode=!1;toggleDarkMode=new Wt;isMenuOpen=!1;isScrolled=!1;activeSection="accueil";onWindowScroll(){this.isScrolled=window.scrollY>50,this.updateActiveSection()}toggleMenu(){this.isMenuOpen=!this.isMenuOpen,this.isMenuOpen?document.body.style.overflow="hidden":document.body.style.overflow="auto"}closeMenu(){this.isMenuOpen=!1,document.body.style.overflow="auto"}scrollTo(e){this.closeMenu();let t=document.getElementById(e);t&&t.scrollIntoView({behavior:"smooth",block:"start"})}updateActiveSection(){let e=["accueil","services","apropos","galerie","contact"],t=window.scrollY+100;for(let i of e){let r=document.getElementById(i);if(r){let s=r.offsetTop,o=s+r.offsetHeight;if(t>=s&&t<o){this.activeSection=i;break}}}}onToggleDarkMode(){this.toggleDarkMode.emit()}static \u0275fac=function(t){return new(t||n)};static \u0275cmp=_n({type:n,selectors:[["app-header"]],hostBindings:function(t,i){t&1&&ht("scroll",function(){return i.onWindowScroll()},!1,Ou)},inputs:{isDarkMode:"isDarkMode"},outputs:{toggleDarkMode:"toggleDarkMode"},decls:28,vars:17,consts:[[1,"header"],[1,"container"],[1,"header-content"],[1,"logo",3,"click"],[1,"fas","fa-broom"],[1,"mobile-menu-btn",3,"click"],[3,"click"],[1,"dark-mode-toggle",3,"click"],["class","mobile-overlay",3,"click",4,"ngIf"],[1,"mobile-overlay",3,"click"]],template:function(t,i){t&1&&(q(0,"header",0)(1,"div",1)(2,"div",2)(3,"div",3),ht("click",function(){return i.scrollTo("accueil")}),Ie(4,"i",4),q(5,"span"),de(6,"Sama Nourou Company"),Y()(),q(7,"button",5),ht("click",function(){return i.toggleMenu()}),Ie(8,"span")(9,"span")(10,"span"),Y(),q(11,"nav")(12,"ul")(13,"li")(14,"a",6),ht("click",function(){return i.scrollTo("accueil")}),de(15,"Accueil"),Y()(),q(16,"li")(17,"a",6),ht("click",function(){return i.scrollTo("services")}),de(18,"Services"),Y()(),q(19,"li")(20,"a",6),ht("click",function(){return i.scrollTo("apropos")}),de(21,"\xC0 propos"),Y()(),q(22,"li")(23,"a",6),ht("click",function(){return i.scrollTo("contact")}),de(24,"Contact"),Y()()()(),q(25,"button",7),ht("click",function(){return i.onToggleDarkMode()}),Ie(26,"i"),Y()()()(),on(27,_N,1,0,"div",8)),t&2&&(Fn("scrolled",i.isScrolled),Pe(7),Fn("active",i.isMenuOpen),Pe(4),Fn("active",i.isMenuOpen),Pe(2),Fn("active",i.activeSection==="accueil"),Pe(3),Fn("active",i.activeSection==="services"),Pe(3),Fn("active",i.activeSection==="apropos"),Pe(3),Fn("active",i.activeSection==="contact"),Pe(4),cr(i.isDarkMode?"fas fa-sun":"fas fa-moon"),Pe(),At("ngIf",i.isMenuOpen))},dependencies:[Sn,nc],styles:['.header[_ngcontent-%COMP%]{position:fixed;top:0;left:0;right:0;z-index:1000;transition:var(--transition);background:transparent;padding:20px 0}.header.scrolled[_ngcontent-%COMP%]{background:var(--bg-primary);backdrop-filter:blur(10px);box-shadow:var(--shadow-md);padding:15px 0}.header-content[_ngcontent-%COMP%]{display:flex;justify-content:space-between;align-items:center}.logo[_ngcontent-%COMP%]{display:flex;align-items:center;gap:10px;font-size:1.5rem;font-weight:700;cursor:pointer;transition:var(--transition)}.logo[_ngcontent-%COMP%]   i[_ngcontent-%COMP%]{color:var(--primary-color);font-size:1.8rem}.logo[_ngcontent-%COMP%]   span[_ngcontent-%COMP%]{background:linear-gradient(135deg,var(--primary-color),var(--primary-light));-webkit-background-clip:text;background-clip:text;color:transparent}.logo[_ngcontent-%COMP%]:hover{transform:scale(1.05)}nav[_ngcontent-%COMP%]   ul[_ngcontent-%COMP%]{display:flex;gap:2rem;list-style:none}nav[_ngcontent-%COMP%]   ul[_ngcontent-%COMP%]   li[_ngcontent-%COMP%]   a[_ngcontent-%COMP%]{color:var(--text-primary);text-decoration:none;font-weight:500;transition:var(--transition);cursor:pointer;position:relative}nav[_ngcontent-%COMP%]   ul[_ngcontent-%COMP%]   li[_ngcontent-%COMP%]   a[_ngcontent-%COMP%]:after{content:"";position:absolute;bottom:-5px;left:0;width:0;height:2px;background:var(--primary-color);transition:var(--transition)}nav[_ngcontent-%COMP%]   ul[_ngcontent-%COMP%]   li[_ngcontent-%COMP%]   a[_ngcontent-%COMP%]:hover:after, nav[_ngcontent-%COMP%]   ul[_ngcontent-%COMP%]   li.active[_ngcontent-%COMP%]   a[_ngcontent-%COMP%]:after{width:100%}nav[_ngcontent-%COMP%]   ul[_ngcontent-%COMP%]   li[_ngcontent-%COMP%]   a[_ngcontent-%COMP%]:hover{color:var(--primary-color)}.dark-mode-toggle[_ngcontent-%COMP%]{background:var(--bg-secondary);border:none;width:40px;height:40px;border-radius:50%;cursor:pointer;transition:var(--transition);color:var(--text-primary);font-size:1.2rem;display:flex;align-items:center;justify-content:center}.dark-mode-toggle[_ngcontent-%COMP%]:hover{background:var(--primary-color);color:#fff;transform:rotate(360deg)}.mobile-menu-btn[_ngcontent-%COMP%]{display:none;flex-direction:column;gap:6px;background:none;border:none;cursor:pointer;z-index:1001}.mobile-menu-btn[_ngcontent-%COMP%]   span[_ngcontent-%COMP%]{width:30px;height:3px;background:var(--text-primary);transition:var(--transition)}.mobile-menu-btn.active[_ngcontent-%COMP%]   span[_ngcontent-%COMP%]:nth-child(1){transform:rotate(45deg) translate(8px,8px)}.mobile-menu-btn.active[_ngcontent-%COMP%]   span[_ngcontent-%COMP%]:nth-child(2){opacity:0}.mobile-menu-btn.active[_ngcontent-%COMP%]   span[_ngcontent-%COMP%]:nth-child(3){transform:rotate(-45deg) translate(7px,-7px)}.mobile-overlay[_ngcontent-%COMP%]{position:fixed;inset:0;background:#00000080;z-index:999}@media (max-width: 768px){.mobile-menu-btn[_ngcontent-%COMP%]{display:flex}nav[_ngcontent-%COMP%]{position:fixed;top:0;right:-100%;width:80%;max-width:300px;height:100vh;background:var(--bg-primary);box-shadow:var(--shadow-lg);transition:var(--transition);z-index:1000;padding:80px 30px}nav.active[_ngcontent-%COMP%]{right:0}nav[_ngcontent-%COMP%]   ul[_ngcontent-%COMP%]{flex-direction:column;gap:1.5rem}nav[_ngcontent-%COMP%]   ul[_ngcontent-%COMP%]   li[_ngcontent-%COMP%]   a[_ngcontent-%COMP%]{font-size:1.2rem}.dark-mode-toggle[_ngcontent-%COMP%]{margin-left:auto}}']})};var Mf="184";var gS=0,Gv=1,vS=2;var qc=1,yS=2,pa=3,xr=0,mn=1,Gi=2,ji=0,ks=1,Xc=2,jv=3,Wv=4,_S=5;var Xr=100,xS=101,MS=102,bS=103,SS=104,ES=200,wS=201,CS=202,TS=203,Hd=204,zd=205,DS=206,AS=207,IS=208,RS=209,NS=210,PS=211,OS=212,FS=213,LS=214,Gd=0,jd=1,Wd=2,Us=3,$d=4,qd=5,Xd=6,Yd=7,$v=0,kS=1,US=2,Si=0,qv=1,Xv=2,Yv=3,Zv=4,Jv=5,Kv=6,Qv=7;var Rv=300,ts=301,zs=302,bf=303,Sf=304,Yc=306,Zd=1e3,Bi=1001,Jd=1002,ln=1003,BS=1004;var Zc=1005;var pn=1006,Ef=1007;var ns=1008;var kn=1009,ey=1010,ty=1011,ma=1012,wf=1013,Ei=1014,wi=1015,Wi=1016,Cf=1017,Tf=1018,ga=1020,ny=35902,iy=35899,ry=1021,sy=1022,si=1023,Vi=1026,is=1027,oy=1028,Df=1029,rs=1030,Af=1031;var If=1033,Jc=33776,Kc=33777,Qc=33778,el=33779,Rf=35840,Nf=35841,Pf=35842,Of=35843,Ff=36196,Lf=37492,kf=37496,Uf=37488,Bf=37489,tl=37490,Vf=37491,Hf=37808,zf=37809,Gf=37810,jf=37811,Wf=37812,$f=37813,qf=37814,Xf=37815,Yf=37816,Zf=37817,Jf=37818,Kf=37819,Qf=37820,eh=37821,th=36492,nh=36494,ih=36495,rh=36283,sh=36284,nl=36285,oh=36286;var Ac=2300,Kd=2301,Vd=2302,Nv=2303,Pv=2400,Ov=2401,Fv=2402;var VS=3200;var ah=0,HS=1,Sr="",$n="srgb",Ic="srgb-linear",Rc="linear",xt="srgb";var Ls=7680;var Lv=519,zS=512,GS=513,jS=514,ch=515,WS=516,$S=517,lh=518,qS=519,kv=35044;var ay="300 es",Mi=2e3,na=2001;function xN(n){for(let e=n.length-1;e>=0;--e)if(n[e]>=65535)return!0;return!1}function MN(n){return ArrayBuffer.isView(n)&&!(n instanceof DataView)}function Nc(n){return document.createElementNS("http://www.w3.org/1999/xhtml",n)}function XS(){let n=Nc("canvas");return n.style.display="block",n}var Xb={},ia=null;function cy(...n){let e="THREE."+n.shift();ia?ia("log",e,...n):console.log(e,...n)}function YS(n){let e=n[0];if(typeof e=="string"&&e.startsWith("TSL:")){let t=n[1];t&&t.isStackTrace?n[0]+=" "+t.getLocation():n[1]='Stack trace not available. Enable "THREE.Node.captureStackTrace" to capture stack traces.'}return n}function Oe(...n){n=YS(n);let e="THREE."+n.shift();if(ia)ia("warn",e,...n);else{let t=n[0];t&&t.isStackTrace?console.warn(t.getError(e)):console.warn(e,...n)}}function Le(...n){n=YS(n);let e="THREE."+n.shift();if(ia)ia("error",e,...n);else{let t=n[0];t&&t.isStackTrace?console.error(t.getError(e)):console.error(e,...n)}}function Qd(...n){let e=n.join(" ");e in Xb||(Xb[e]=!0,Oe(...n))}function ZS(n,e,t){return new Promise(function(i,r){function s(){switch(n.clientWaitSync(e,n.SYNC_FLUSH_COMMANDS_BIT,0)){case n.WAIT_FAILED:r();break;case n.TIMEOUT_EXPIRED:setTimeout(s,t);break;default:i()}}setTimeout(s,t)})}var JS={[Gd]:jd,[Wd]:Xd,[$d]:Yd,[Us]:qd,[jd]:Gd,[Xd]:Wd,[Yd]:$d,[qd]:Us},Hi=class{addEventListener(e,t){this._listeners===void 0&&(this._listeners={});let i=this._listeners;i[e]===void 0&&(i[e]=[]),i[e].indexOf(t)===-1&&i[e].push(t)}hasEventListener(e,t){let i=this._listeners;return i===void 0?!1:i[e]!==void 0&&i[e].indexOf(t)!==-1}removeEventListener(e,t){let i=this._listeners;if(i===void 0)return;let r=i[e];if(r!==void 0){let s=r.indexOf(t);s!==-1&&r.splice(s,1)}}dispatchEvent(e){let t=this._listeners;if(t===void 0)return;let i=t[e.type];if(i!==void 0){e.target=this;let r=i.slice(0);for(let s=0,o=r.length;s<o;s++)r[s].call(this,e);e.target=null}}},En=["00","01","02","03","04","05","06","07","08","09","0a","0b","0c","0d","0e","0f","10","11","12","13","14","15","16","17","18","19","1a","1b","1c","1d","1e","1f","20","21","22","23","24","25","26","27","28","29","2a","2b","2c","2d","2e","2f","30","31","32","33","34","35","36","37","38","39","3a","3b","3c","3d","3e","3f","40","41","42","43","44","45","46","47","48","49","4a","4b","4c","4d","4e","4f","50","51","52","53","54","55","56","57","58","59","5a","5b","5c","5d","5e","5f","60","61","62","63","64","65","66","67","68","69","6a","6b","6c","6d","6e","6f","70","71","72","73","74","75","76","77","78","79","7a","7b","7c","7d","7e","7f","80","81","82","83","84","85","86","87","88","89","8a","8b","8c","8d","8e","8f","90","91","92","93","94","95","96","97","98","99","9a","9b","9c","9d","9e","9f","a0","a1","a2","a3","a4","a5","a6","a7","a8","a9","aa","ab","ac","ad","ae","af","b0","b1","b2","b3","b4","b5","b6","b7","b8","b9","ba","bb","bc","bd","be","bf","c0","c1","c2","c3","c4","c5","c6","c7","c8","c9","ca","cb","cc","cd","ce","cf","d0","d1","d2","d3","d4","d5","d6","d7","d8","d9","da","db","dc","dd","de","df","e0","e1","e2","e3","e4","e5","e6","e7","e8","e9","ea","eb","ec","ed","ee","ef","f0","f1","f2","f3","f4","f5","f6","f7","f8","f9","fa","fb","fc","fd","fe","ff"];var av=Math.PI/180,ef=180/Math.PI;function il(){let n=Math.random()*4294967295|0,e=Math.random()*4294967295|0,t=Math.random()*4294967295|0,i=Math.random()*4294967295|0;return(En[n&255]+En[n>>8&255]+En[n>>16&255]+En[n>>24&255]+"-"+En[e&255]+En[e>>8&255]+"-"+En[e>>16&15|64]+En[e>>24&255]+"-"+En[t&63|128]+En[t>>8&255]+"-"+En[t>>16&255]+En[t>>24&255]+En[i&255]+En[i>>8&255]+En[i>>16&255]+En[i>>24&255]).toLowerCase()}function ut(n,e,t){return Math.max(e,Math.min(t,n))}function bN(n,e){return(n%e+e)%e}function cv(n,e,t){return(1-t)*n+t*e}function Ec(n,e){switch(e.constructor){case Float32Array:return n;case Uint32Array:return n/4294967295;case Uint16Array:return n/65535;case Uint8Array:return n/255;case Int32Array:return Math.max(n/2147483647,-1);case Int16Array:return Math.max(n/32767,-1);case Int8Array:return Math.max(n/127,-1);default:throw new Error("Invalid component type.")}}function Ln(n,e){switch(e.constructor){case Float32Array:return n;case Uint32Array:return Math.round(n*4294967295);case Uint16Array:return Math.round(n*65535);case Uint8Array:return Math.round(n*255);case Int32Array:return Math.round(n*2147483647);case Int16Array:return Math.round(n*32767);case Int8Array:return Math.round(n*127);default:throw new Error("Invalid component type.")}}var gt=class n{static{n.prototype.isVector2=!0}constructor(e=0,t=0){this.x=e,this.y=t}get width(){return this.x}set width(e){this.x=e}get height(){return this.y}set height(e){this.y=e}set(e,t){return this.x=e,this.y=t,this}setScalar(e){return this.x=e,this.y=e,this}setX(e){return this.x=e,this}setY(e){return this.y=e,this}setComponent(e,t){switch(e){case 0:this.x=t;break;case 1:this.y=t;break;default:throw new Error("index is out of range: "+e)}return this}getComponent(e){switch(e){case 0:return this.x;case 1:return this.y;default:throw new Error("index is out of range: "+e)}}clone(){return new this.constructor(this.x,this.y)}copy(e){return this.x=e.x,this.y=e.y,this}add(e){return this.x+=e.x,this.y+=e.y,this}addScalar(e){return this.x+=e,this.y+=e,this}addVectors(e,t){return this.x=e.x+t.x,this.y=e.y+t.y,this}addScaledVector(e,t){return this.x+=e.x*t,this.y+=e.y*t,this}sub(e){return this.x-=e.x,this.y-=e.y,this}subScalar(e){return this.x-=e,this.y-=e,this}subVectors(e,t){return this.x=e.x-t.x,this.y=e.y-t.y,this}multiply(e){return this.x*=e.x,this.y*=e.y,this}multiplyScalar(e){return this.x*=e,this.y*=e,this}divide(e){return this.x/=e.x,this.y/=e.y,this}divideScalar(e){return this.multiplyScalar(1/e)}applyMatrix3(e){let t=this.x,i=this.y,r=e.elements;return this.x=r[0]*t+r[3]*i+r[6],this.y=r[1]*t+r[4]*i+r[7],this}min(e){return this.x=Math.min(this.x,e.x),this.y=Math.min(this.y,e.y),this}max(e){return this.x=Math.max(this.x,e.x),this.y=Math.max(this.y,e.y),this}clamp(e,t){return this.x=ut(this.x,e.x,t.x),this.y=ut(this.y,e.y,t.y),this}clampScalar(e,t){return this.x=ut(this.x,e,t),this.y=ut(this.y,e,t),this}clampLength(e,t){let i=this.length();return this.divideScalar(i||1).multiplyScalar(ut(i,e,t))}floor(){return this.x=Math.floor(this.x),this.y=Math.floor(this.y),this}ceil(){return this.x=Math.ceil(this.x),this.y=Math.ceil(this.y),this}round(){return this.x=Math.round(this.x),this.y=Math.round(this.y),this}roundToZero(){return this.x=Math.trunc(this.x),this.y=Math.trunc(this.y),this}negate(){return this.x=-this.x,this.y=-this.y,this}dot(e){return this.x*e.x+this.y*e.y}cross(e){return this.x*e.y-this.y*e.x}lengthSq(){return this.x*this.x+this.y*this.y}length(){return Math.sqrt(this.x*this.x+this.y*this.y)}manhattanLength(){return Math.abs(this.x)+Math.abs(this.y)}normalize(){return this.divideScalar(this.length()||1)}angle(){return Math.atan2(-this.y,-this.x)+Math.PI}angleTo(e){let t=Math.sqrt(this.lengthSq()*e.lengthSq());if(t===0)return Math.PI/2;let i=this.dot(e)/t;return Math.acos(ut(i,-1,1))}distanceTo(e){return Math.sqrt(this.distanceToSquared(e))}distanceToSquared(e){let t=this.x-e.x,i=this.y-e.y;return t*t+i*i}manhattanDistanceTo(e){return Math.abs(this.x-e.x)+Math.abs(this.y-e.y)}setLength(e){return this.normalize().multiplyScalar(e)}lerp(e,t){return this.x+=(e.x-this.x)*t,this.y+=(e.y-this.y)*t,this}lerpVectors(e,t,i){return this.x=e.x+(t.x-e.x)*i,this.y=e.y+(t.y-e.y)*i,this}equals(e){return e.x===this.x&&e.y===this.y}fromArray(e,t=0){return this.x=e[t],this.y=e[t+1],this}toArray(e=[],t=0){return e[t]=this.x,e[t+1]=this.y,e}fromBufferAttribute(e,t){return this.x=e.getX(t),this.y=e.getY(t),this}rotateAround(e,t){let i=Math.cos(t),r=Math.sin(t),s=this.x-e.x,o=this.y-e.y;return this.x=s*i-o*r+e.x,this.y=s*r+o*i+e.y,this}random(){return this.x=Math.random(),this.y=Math.random(),this}*[Symbol.iterator](){yield this.x,yield this.y}},zi=class{constructor(e=0,t=0,i=0,r=1){this.isQuaternion=!0,this._x=e,this._y=t,this._z=i,this._w=r}static slerpFlat(e,t,i,r,s,o,a){let c=i[r+0],l=i[r+1],u=i[r+2],f=i[r+3],d=s[o+0],h=s[o+1],g=s[o+2],x=s[o+3];if(f!==x||c!==d||l!==h||u!==g){let m=c*d+l*h+u*g+f*x;m<0&&(d=-d,h=-h,g=-g,x=-x,m=-m);let p=1-a;if(m<.9995){let b=Math.acos(m),w=Math.sin(b);p=Math.sin(p*b)/w,a=Math.sin(a*b)/w,c=c*p+d*a,l=l*p+h*a,u=u*p+g*a,f=f*p+x*a}else{c=c*p+d*a,l=l*p+h*a,u=u*p+g*a,f=f*p+x*a;let b=1/Math.sqrt(c*c+l*l+u*u+f*f);c*=b,l*=b,u*=b,f*=b}}e[t]=c,e[t+1]=l,e[t+2]=u,e[t+3]=f}static multiplyQuaternionsFlat(e,t,i,r,s,o){let a=i[r],c=i[r+1],l=i[r+2],u=i[r+3],f=s[o],d=s[o+1],h=s[o+2],g=s[o+3];return e[t]=a*g+u*f+c*h-l*d,e[t+1]=c*g+u*d+l*f-a*h,e[t+2]=l*g+u*h+a*d-c*f,e[t+3]=u*g-a*f-c*d-l*h,e}get x(){return this._x}set x(e){this._x=e,this._onChangeCallback()}get y(){return this._y}set y(e){this._y=e,this._onChangeCallback()}get z(){return this._z}set z(e){this._z=e,this._onChangeCallback()}get w(){return this._w}set w(e){this._w=e,this._onChangeCallback()}set(e,t,i,r){return this._x=e,this._y=t,this._z=i,this._w=r,this._onChangeCallback(),this}clone(){return new this.constructor(this._x,this._y,this._z,this._w)}copy(e){return this._x=e.x,this._y=e.y,this._z=e.z,this._w=e.w,this._onChangeCallback(),this}setFromEuler(e,t=!0){let i=e._x,r=e._y,s=e._z,o=e._order,a=Math.cos,c=Math.sin,l=a(i/2),u=a(r/2),f=a(s/2),d=c(i/2),h=c(r/2),g=c(s/2);switch(o){case"XYZ":this._x=d*u*f+l*h*g,this._y=l*h*f-d*u*g,this._z=l*u*g+d*h*f,this._w=l*u*f-d*h*g;break;case"YXZ":this._x=d*u*f+l*h*g,this._y=l*h*f-d*u*g,this._z=l*u*g-d*h*f,this._w=l*u*f+d*h*g;break;case"ZXY":this._x=d*u*f-l*h*g,this._y=l*h*f+d*u*g,this._z=l*u*g+d*h*f,this._w=l*u*f-d*h*g;break;case"ZYX":this._x=d*u*f-l*h*g,this._y=l*h*f+d*u*g,this._z=l*u*g-d*h*f,this._w=l*u*f+d*h*g;break;case"YZX":this._x=d*u*f+l*h*g,this._y=l*h*f+d*u*g,this._z=l*u*g-d*h*f,this._w=l*u*f-d*h*g;break;case"XZY":this._x=d*u*f-l*h*g,this._y=l*h*f-d*u*g,this._z=l*u*g+d*h*f,this._w=l*u*f+d*h*g;break;default:Oe("Quaternion: .setFromEuler() encountered an unknown order: "+o)}return t===!0&&this._onChangeCallback(),this}setFromAxisAngle(e,t){let i=t/2,r=Math.sin(i);return this._x=e.x*r,this._y=e.y*r,this._z=e.z*r,this._w=Math.cos(i),this._onChangeCallback(),this}setFromRotationMatrix(e){let t=e.elements,i=t[0],r=t[4],s=t[8],o=t[1],a=t[5],c=t[9],l=t[2],u=t[6],f=t[10],d=i+a+f;if(d>0){let h=.5/Math.sqrt(d+1);this._w=.25/h,this._x=(u-c)*h,this._y=(s-l)*h,this._z=(o-r)*h}else if(i>a&&i>f){let h=2*Math.sqrt(1+i-a-f);this._w=(u-c)/h,this._x=.25*h,this._y=(r+o)/h,this._z=(s+l)/h}else if(a>f){let h=2*Math.sqrt(1+a-i-f);this._w=(s-l)/h,this._x=(r+o)/h,this._y=.25*h,this._z=(c+u)/h}else{let h=2*Math.sqrt(1+f-i-a);this._w=(o-r)/h,this._x=(s+l)/h,this._y=(c+u)/h,this._z=.25*h}return this._onChangeCallback(),this}setFromUnitVectors(e,t){let i=e.dot(t)+1;return i<1e-8?(i=0,Math.abs(e.x)>Math.abs(e.z)?(this._x=-e.y,this._y=e.x,this._z=0,this._w=i):(this._x=0,this._y=-e.z,this._z=e.y,this._w=i)):(this._x=e.y*t.z-e.z*t.y,this._y=e.z*t.x-e.x*t.z,this._z=e.x*t.y-e.y*t.x,this._w=i),this.normalize()}angleTo(e){return 2*Math.acos(Math.abs(ut(this.dot(e),-1,1)))}rotateTowards(e,t){let i=this.angleTo(e);if(i===0)return this;let r=Math.min(1,t/i);return this.slerp(e,r),this}identity(){return this.set(0,0,0,1)}invert(){return this.conjugate()}conjugate(){return this._x*=-1,this._y*=-1,this._z*=-1,this._onChangeCallback(),this}dot(e){return this._x*e._x+this._y*e._y+this._z*e._z+this._w*e._w}lengthSq(){return this._x*this._x+this._y*this._y+this._z*this._z+this._w*this._w}length(){return Math.sqrt(this._x*this._x+this._y*this._y+this._z*this._z+this._w*this._w)}normalize(){let e=this.length();return e===0?(this._x=0,this._y=0,this._z=0,this._w=1):(e=1/e,this._x=this._x*e,this._y=this._y*e,this._z=this._z*e,this._w=this._w*e),this._onChangeCallback(),this}multiply(e){return this.multiplyQuaternions(this,e)}premultiply(e){return this.multiplyQuaternions(e,this)}multiplyQuaternions(e,t){let i=e._x,r=e._y,s=e._z,o=e._w,a=t._x,c=t._y,l=t._z,u=t._w;return this._x=i*u+o*a+r*l-s*c,this._y=r*u+o*c+s*a-i*l,this._z=s*u+o*l+i*c-r*a,this._w=o*u-i*a-r*c-s*l,this._onChangeCallback(),this}slerp(e,t){let i=e._x,r=e._y,s=e._z,o=e._w,a=this.dot(e);a<0&&(i=-i,r=-r,s=-s,o=-o,a=-a);let c=1-t;if(a<.9995){let l=Math.acos(a),u=Math.sin(l);c=Math.sin(c*l)/u,t=Math.sin(t*l)/u,this._x=this._x*c+i*t,this._y=this._y*c+r*t,this._z=this._z*c+s*t,this._w=this._w*c+o*t,this._onChangeCallback()}else this._x=this._x*c+i*t,this._y=this._y*c+r*t,this._z=this._z*c+s*t,this._w=this._w*c+o*t,this.normalize();return this}slerpQuaternions(e,t,i){return this.copy(e).slerp(t,i)}random(){let e=2*Math.PI*Math.random(),t=2*Math.PI*Math.random(),i=Math.random(),r=Math.sqrt(1-i),s=Math.sqrt(i);return this.set(r*Math.sin(e),r*Math.cos(e),s*Math.sin(t),s*Math.cos(t))}equals(e){return e._x===this._x&&e._y===this._y&&e._z===this._z&&e._w===this._w}fromArray(e,t=0){return this._x=e[t],this._y=e[t+1],this._z=e[t+2],this._w=e[t+3],this._onChangeCallback(),this}toArray(e=[],t=0){return e[t]=this._x,e[t+1]=this._y,e[t+2]=this._z,e[t+3]=this._w,e}fromBufferAttribute(e,t){return this._x=e.getX(t),this._y=e.getY(t),this._z=e.getZ(t),this._w=e.getW(t),this._onChangeCallback(),this}toJSON(){return this.toArray()}_onChange(e){return this._onChangeCallback=e,this}_onChangeCallback(){}*[Symbol.iterator](){yield this._x,yield this._y,yield this._z,yield this._w}},k=class n{static{n.prototype.isVector3=!0}constructor(e=0,t=0,i=0){this.x=e,this.y=t,this.z=i}set(e,t,i){return i===void 0&&(i=this.z),this.x=e,this.y=t,this.z=i,this}setScalar(e){return this.x=e,this.y=e,this.z=e,this}setX(e){return this.x=e,this}setY(e){return this.y=e,this}setZ(e){return this.z=e,this}setComponent(e,t){switch(e){case 0:this.x=t;break;case 1:this.y=t;break;case 2:this.z=t;break;default:throw new Error("index is out of range: "+e)}return this}getComponent(e){switch(e){case 0:return this.x;case 1:return this.y;case 2:return this.z;default:throw new Error("index is out of range: "+e)}}clone(){return new this.constructor(this.x,this.y,this.z)}copy(e){return this.x=e.x,this.y=e.y,this.z=e.z,this}add(e){return this.x+=e.x,this.y+=e.y,this.z+=e.z,this}addScalar(e){return this.x+=e,this.y+=e,this.z+=e,this}addVectors(e,t){return this.x=e.x+t.x,this.y=e.y+t.y,this.z=e.z+t.z,this}addScaledVector(e,t){return this.x+=e.x*t,this.y+=e.y*t,this.z+=e.z*t,this}sub(e){return this.x-=e.x,this.y-=e.y,this.z-=e.z,this}subScalar(e){return this.x-=e,this.y-=e,this.z-=e,this}subVectors(e,t){return this.x=e.x-t.x,this.y=e.y-t.y,this.z=e.z-t.z,this}multiply(e){return this.x*=e.x,this.y*=e.y,this.z*=e.z,this}multiplyScalar(e){return this.x*=e,this.y*=e,this.z*=e,this}multiplyVectors(e,t){return this.x=e.x*t.x,this.y=e.y*t.y,this.z=e.z*t.z,this}applyEuler(e){return this.applyQuaternion(Yb.setFromEuler(e))}applyAxisAngle(e,t){return this.applyQuaternion(Yb.setFromAxisAngle(e,t))}applyMatrix3(e){let t=this.x,i=this.y,r=this.z,s=e.elements;return this.x=s[0]*t+s[3]*i+s[6]*r,this.y=s[1]*t+s[4]*i+s[7]*r,this.z=s[2]*t+s[5]*i+s[8]*r,this}applyNormalMatrix(e){return this.applyMatrix3(e).normalize()}applyMatrix4(e){let t=this.x,i=this.y,r=this.z,s=e.elements,o=1/(s[3]*t+s[7]*i+s[11]*r+s[15]);return this.x=(s[0]*t+s[4]*i+s[8]*r+s[12])*o,this.y=(s[1]*t+s[5]*i+s[9]*r+s[13])*o,this.z=(s[2]*t+s[6]*i+s[10]*r+s[14])*o,this}applyQuaternion(e){let t=this.x,i=this.y,r=this.z,s=e.x,o=e.y,a=e.z,c=e.w,l=2*(o*r-a*i),u=2*(a*t-s*r),f=2*(s*i-o*t);return this.x=t+c*l+o*f-a*u,this.y=i+c*u+a*l-s*f,this.z=r+c*f+s*u-o*l,this}project(e){return this.applyMatrix4(e.matrixWorldInverse).applyMatrix4(e.projectionMatrix)}unproject(e){return this.applyMatrix4(e.projectionMatrixInverse).applyMatrix4(e.matrixWorld)}transformDirection(e){let t=this.x,i=this.y,r=this.z,s=e.elements;return this.x=s[0]*t+s[4]*i+s[8]*r,this.y=s[1]*t+s[5]*i+s[9]*r,this.z=s[2]*t+s[6]*i+s[10]*r,this.normalize()}divide(e){return this.x/=e.x,this.y/=e.y,this.z/=e.z,this}divideScalar(e){return this.multiplyScalar(1/e)}min(e){return this.x=Math.min(this.x,e.x),this.y=Math.min(this.y,e.y),this.z=Math.min(this.z,e.z),this}max(e){return this.x=Math.max(this.x,e.x),this.y=Math.max(this.y,e.y),this.z=Math.max(this.z,e.z),this}clamp(e,t){return this.x=ut(this.x,e.x,t.x),this.y=ut(this.y,e.y,t.y),this.z=ut(this.z,e.z,t.z),this}clampScalar(e,t){return this.x=ut(this.x,e,t),this.y=ut(this.y,e,t),this.z=ut(this.z,e,t),this}clampLength(e,t){let i=this.length();return this.divideScalar(i||1).multiplyScalar(ut(i,e,t))}floor(){return this.x=Math.floor(this.x),this.y=Math.floor(this.y),this.z=Math.floor(this.z),this}ceil(){return this.x=Math.ceil(this.x),this.y=Math.ceil(this.y),this.z=Math.ceil(this.z),this}round(){return this.x=Math.round(this.x),this.y=Math.round(this.y),this.z=Math.round(this.z),this}roundToZero(){return this.x=Math.trunc(this.x),this.y=Math.trunc(this.y),this.z=Math.trunc(this.z),this}negate(){return this.x=-this.x,this.y=-this.y,this.z=-this.z,this}dot(e){return this.x*e.x+this.y*e.y+this.z*e.z}lengthSq(){return this.x*this.x+this.y*this.y+this.z*this.z}length(){return Math.sqrt(this.x*this.x+this.y*this.y+this.z*this.z)}manhattanLength(){return Math.abs(this.x)+Math.abs(this.y)+Math.abs(this.z)}normalize(){return this.divideScalar(this.length()||1)}setLength(e){return this.normalize().multiplyScalar(e)}lerp(e,t){return this.x+=(e.x-this.x)*t,this.y+=(e.y-this.y)*t,this.z+=(e.z-this.z)*t,this}lerpVectors(e,t,i){return this.x=e.x+(t.x-e.x)*i,this.y=e.y+(t.y-e.y)*i,this.z=e.z+(t.z-e.z)*i,this}cross(e){return this.crossVectors(this,e)}crossVectors(e,t){let i=e.x,r=e.y,s=e.z,o=t.x,a=t.y,c=t.z;return this.x=r*c-s*a,this.y=s*o-i*c,this.z=i*a-r*o,this}projectOnVector(e){let t=e.lengthSq();if(t===0)return this.set(0,0,0);let i=e.dot(this)/t;return this.copy(e).multiplyScalar(i)}projectOnPlane(e){return lv.copy(this).projectOnVector(e),this.sub(lv)}reflect(e){return this.sub(lv.copy(e).multiplyScalar(2*this.dot(e)))}angleTo(e){let t=Math.sqrt(this.lengthSq()*e.lengthSq());if(t===0)return Math.PI/2;let i=this.dot(e)/t;return Math.acos(ut(i,-1,1))}distanceTo(e){return Math.sqrt(this.distanceToSquared(e))}distanceToSquared(e){let t=this.x-e.x,i=this.y-e.y,r=this.z-e.z;return t*t+i*i+r*r}manhattanDistanceTo(e){return Math.abs(this.x-e.x)+Math.abs(this.y-e.y)+Math.abs(this.z-e.z)}setFromSpherical(e){return this.setFromSphericalCoords(e.radius,e.phi,e.theta)}setFromSphericalCoords(e,t,i){let r=Math.sin(t)*e;return this.x=r*Math.sin(i),this.y=Math.cos(t)*e,this.z=r*Math.cos(i),this}setFromCylindrical(e){return this.setFromCylindricalCoords(e.radius,e.theta,e.y)}setFromCylindricalCoords(e,t,i){return this.x=e*Math.sin(t),this.y=i,this.z=e*Math.cos(t),this}setFromMatrixPosition(e){let t=e.elements;return this.x=t[12],this.y=t[13],this.z=t[14],this}setFromMatrixScale(e){let t=this.setFromMatrixColumn(e,0).length(),i=this.setFromMatrixColumn(e,1).length(),r=this.setFromMatrixColumn(e,2).length();return this.x=t,this.y=i,this.z=r,this}setFromMatrixColumn(e,t){return this.fromArray(e.elements,t*4)}setFromMatrix3Column(e,t){return this.fromArray(e.elements,t*3)}setFromEuler(e){return this.x=e._x,this.y=e._y,this.z=e._z,this}setFromColor(e){return this.x=e.r,this.y=e.g,this.z=e.b,this}equals(e){return e.x===this.x&&e.y===this.y&&e.z===this.z}fromArray(e,t=0){return this.x=e[t],this.y=e[t+1],this.z=e[t+2],this}toArray(e=[],t=0){return e[t]=this.x,e[t+1]=this.y,e[t+2]=this.z,e}fromBufferAttribute(e,t){return this.x=e.getX(t),this.y=e.getY(t),this.z=e.getZ(t),this}random(){return this.x=Math.random(),this.y=Math.random(),this.z=Math.random(),this}randomDirection(){let e=Math.random()*Math.PI*2,t=Math.random()*2-1,i=Math.sqrt(1-t*t);return this.x=i*Math.cos(e),this.y=t,this.z=i*Math.sin(e),this}*[Symbol.iterator](){yield this.x,yield this.y,yield this.z}},lv=new k,Yb=new zi,Be=class n{static{n.prototype.isMatrix3=!0}constructor(e,t,i,r,s,o,a,c,l){this.elements=[1,0,0,0,1,0,0,0,1],e!==void 0&&this.set(e,t,i,r,s,o,a,c,l)}set(e,t,i,r,s,o,a,c,l){let u=this.elements;return u[0]=e,u[1]=r,u[2]=a,u[3]=t,u[4]=s,u[5]=c,u[6]=i,u[7]=o,u[8]=l,this}identity(){return this.set(1,0,0,0,1,0,0,0,1),this}copy(e){let t=this.elements,i=e.elements;return t[0]=i[0],t[1]=i[1],t[2]=i[2],t[3]=i[3],t[4]=i[4],t[5]=i[5],t[6]=i[6],t[7]=i[7],t[8]=i[8],this}extractBasis(e,t,i){return e.setFromMatrix3Column(this,0),t.setFromMatrix3Column(this,1),i.setFromMatrix3Column(this,2),this}setFromMatrix4(e){let t=e.elements;return this.set(t[0],t[4],t[8],t[1],t[5],t[9],t[2],t[6],t[10]),this}multiply(e){return this.multiplyMatrices(this,e)}premultiply(e){return this.multiplyMatrices(e,this)}multiplyMatrices(e,t){let i=e.elements,r=t.elements,s=this.elements,o=i[0],a=i[3],c=i[6],l=i[1],u=i[4],f=i[7],d=i[2],h=i[5],g=i[8],x=r[0],m=r[3],p=r[6],b=r[1],w=r[4],S=r[7],D=r[2],E=r[5],A=r[8];return s[0]=o*x+a*b+c*D,s[3]=o*m+a*w+c*E,s[6]=o*p+a*S+c*A,s[1]=l*x+u*b+f*D,s[4]=l*m+u*w+f*E,s[7]=l*p+u*S+f*A,s[2]=d*x+h*b+g*D,s[5]=d*m+h*w+g*E,s[8]=d*p+h*S+g*A,this}multiplyScalar(e){let t=this.elements;return t[0]*=e,t[3]*=e,t[6]*=e,t[1]*=e,t[4]*=e,t[7]*=e,t[2]*=e,t[5]*=e,t[8]*=e,this}determinant(){let e=this.elements,t=e[0],i=e[1],r=e[2],s=e[3],o=e[4],a=e[5],c=e[6],l=e[7],u=e[8];return t*o*u-t*a*l-i*s*u+i*a*c+r*s*l-r*o*c}invert(){let e=this.elements,t=e[0],i=e[1],r=e[2],s=e[3],o=e[4],a=e[5],c=e[6],l=e[7],u=e[8],f=u*o-a*l,d=a*c-u*s,h=l*s-o*c,g=t*f+i*d+r*h;if(g===0)return this.set(0,0,0,0,0,0,0,0,0);let x=1/g;return e[0]=f*x,e[1]=(r*l-u*i)*x,e[2]=(a*i-r*o)*x,e[3]=d*x,e[4]=(u*t-r*c)*x,e[5]=(r*s-a*t)*x,e[6]=h*x,e[7]=(i*c-l*t)*x,e[8]=(o*t-i*s)*x,this}transpose(){let e,t=this.elements;return e=t[1],t[1]=t[3],t[3]=e,e=t[2],t[2]=t[6],t[6]=e,e=t[5],t[5]=t[7],t[7]=e,this}getNormalMatrix(e){return this.setFromMatrix4(e).invert().transpose()}transposeIntoArray(e){let t=this.elements;return e[0]=t[0],e[1]=t[3],e[2]=t[6],e[3]=t[1],e[4]=t[4],e[5]=t[7],e[6]=t[2],e[7]=t[5],e[8]=t[8],this}setUvTransform(e,t,i,r,s,o,a){let c=Math.cos(s),l=Math.sin(s);return this.set(i*c,i*l,-i*(c*o+l*a)+o+e,-r*l,r*c,-r*(-l*o+c*a)+a+t,0,0,1),this}scale(e,t){return this.premultiply(uv.makeScale(e,t)),this}rotate(e){return this.premultiply(uv.makeRotation(-e)),this}translate(e,t){return this.premultiply(uv.makeTranslation(e,t)),this}makeTranslation(e,t){return e.isVector2?this.set(1,0,e.x,0,1,e.y,0,0,1):this.set(1,0,e,0,1,t,0,0,1),this}makeRotation(e){let t=Math.cos(e),i=Math.sin(e);return this.set(t,-i,0,i,t,0,0,0,1),this}makeScale(e,t){return this.set(e,0,0,0,t,0,0,0,1),this}equals(e){let t=this.elements,i=e.elements;for(let r=0;r<9;r++)if(t[r]!==i[r])return!1;return!0}fromArray(e,t=0){for(let i=0;i<9;i++)this.elements[i]=e[i+t];return this}toArray(e=[],t=0){let i=this.elements;return e[t]=i[0],e[t+1]=i[1],e[t+2]=i[2],e[t+3]=i[3],e[t+4]=i[4],e[t+5]=i[5],e[t+6]=i[6],e[t+7]=i[7],e[t+8]=i[8],e}clone(){return new this.constructor().fromArray(this.elements)}},uv=new Be,Zb=new Be().set(.4123908,.3575843,.1804808,.212639,.7151687,.0721923,.0193308,.1191948,.9505322),Jb=new Be().set(3.2409699,-1.5373832,-.4986108,-.9692436,1.8759675,.0415551,.0556301,-.203977,1.0569715);function SN(){let n={enabled:!0,workingColorSpace:Ic,spaces:{},convert:function(r,s,o){return this.enabled===!1||s===o||!s||!o||(this.spaces[s].transfer===xt&&(r.r=_r(r.r),r.g=_r(r.g),r.b=_r(r.b)),this.spaces[s].primaries!==this.spaces[o].primaries&&(r.applyMatrix3(this.spaces[s].toXYZ),r.applyMatrix3(this.spaces[o].fromXYZ)),this.spaces[o].transfer===xt&&(r.r=ta(r.r),r.g=ta(r.g),r.b=ta(r.b))),r},workingToColorSpace:function(r,s){return this.convert(r,this.workingColorSpace,s)},colorSpaceToWorking:function(r,s){return this.convert(r,s,this.workingColorSpace)},getPrimaries:function(r){return this.spaces[r].primaries},getTransfer:function(r){return r===Sr?Rc:this.spaces[r].transfer},getToneMappingMode:function(r){return this.spaces[r].outputColorSpaceConfig.toneMappingMode||"standard"},getLuminanceCoefficients:function(r,s=this.workingColorSpace){return r.fromArray(this.spaces[s].luminanceCoefficients)},define:function(r){Object.assign(this.spaces,r)},_getMatrix:function(r,s,o){return r.copy(this.spaces[s].toXYZ).multiply(this.spaces[o].fromXYZ)},_getDrawingBufferColorSpace:function(r){return this.spaces[r].outputColorSpaceConfig.drawingBufferColorSpace},_getUnpackColorSpace:function(r=this.workingColorSpace){return this.spaces[r].workingColorSpaceConfig.unpackColorSpace},fromWorkingColorSpace:function(r,s){return Qd("ColorManagement: .fromWorkingColorSpace() has been renamed to .workingToColorSpace()."),n.workingToColorSpace(r,s)},toWorkingColorSpace:function(r,s){return Qd("ColorManagement: .toWorkingColorSpace() has been renamed to .colorSpaceToWorking()."),n.colorSpaceToWorking(r,s)}},e=[.64,.33,.3,.6,.15,.06],t=[.2126,.7152,.0722],i=[.3127,.329];return n.define({[Ic]:{primaries:e,whitePoint:i,transfer:Rc,toXYZ:Zb,fromXYZ:Jb,luminanceCoefficients:t,workingColorSpaceConfig:{unpackColorSpace:$n},outputColorSpaceConfig:{drawingBufferColorSpace:$n}},[$n]:{primaries:e,whitePoint:i,transfer:xt,toXYZ:Zb,fromXYZ:Jb,luminanceCoefficients:t,outputColorSpaceConfig:{drawingBufferColorSpace:$n}}}),n}var at=SN();function _r(n){return n<.04045?n*.0773993808:Math.pow(n*.9478672986+.0521327014,2.4)}function ta(n){return n<.0031308?n*12.92:1.055*Math.pow(n,.41666)-.055}var Go,tf=class{static getDataURL(e,t="image/png"){if(/^data:/i.test(e.src)||typeof HTMLCanvasElement>"u")return e.src;let i;if(e instanceof HTMLCanvasElement)i=e;else{Go===void 0&&(Go=Nc("canvas")),Go.width=e.width,Go.height=e.height;let r=Go.getContext("2d");e instanceof ImageData?r.putImageData(e,0,0):r.drawImage(e,0,0,e.width,e.height),i=Go}return i.toDataURL(t)}static sRGBToLinear(e){if(typeof HTMLImageElement<"u"&&e instanceof HTMLImageElement||typeof HTMLCanvasElement<"u"&&e instanceof HTMLCanvasElement||typeof ImageBitmap<"u"&&e instanceof ImageBitmap){let t=Nc("canvas");t.width=e.width,t.height=e.height;let i=t.getContext("2d");i.drawImage(e,0,0,e.width,e.height);let r=i.getImageData(0,0,e.width,e.height),s=r.data;for(let o=0;o<s.length;o++)s[o]=_r(s[o]/255)*255;return i.putImageData(r,0,0),t}else if(e.data){let t=e.data.slice(0);for(let i=0;i<t.length;i++)t instanceof Uint8Array||t instanceof Uint8ClampedArray?t[i]=Math.floor(_r(t[i]/255)*255):t[i]=_r(t[i]);return{data:t,width:e.width,height:e.height}}else return Oe("ImageUtils.sRGBToLinear(): Unsupported image type. No color space conversion applied."),e}},EN=0,ra=class{constructor(e=null){this.isSource=!0,Object.defineProperty(this,"id",{value:EN++}),this.uuid=il(),this.data=e,this.dataReady=!0,this.version=0}getSize(e){let t=this.data;return typeof HTMLVideoElement<"u"&&t instanceof HTMLVideoElement?e.set(t.videoWidth,t.videoHeight,0):typeof VideoFrame<"u"&&t instanceof VideoFrame?e.set(t.displayWidth,t.displayHeight,0):t!==null?e.set(t.width,t.height,t.depth||0):e.set(0,0,0),e}set needsUpdate(e){e===!0&&this.version++}toJSON(e){let t=e===void 0||typeof e=="string";if(!t&&e.images[this.uuid]!==void 0)return e.images[this.uuid];let i={uuid:this.uuid,url:""},r=this.data;if(r!==null){let s;if(Array.isArray(r)){s=[];for(let o=0,a=r.length;o<a;o++)r[o].isDataTexture?s.push(dv(r[o].image)):s.push(dv(r[o]))}else s=dv(r);i.url=s}return t||(e.images[this.uuid]=i),i}};function dv(n){return typeof HTMLImageElement<"u"&&n instanceof HTMLImageElement||typeof HTMLCanvasElement<"u"&&n instanceof HTMLCanvasElement||typeof ImageBitmap<"u"&&n instanceof ImageBitmap?tf.getDataURL(n):n.data?{data:Array.from(n.data),width:n.width,height:n.height,type:n.data.constructor.name}:(Oe("Texture: Unable to serialize Texture."),{})}var wN=0,fv=new k,Er=(()=>{class n extends Hi{constructor(t=n.DEFAULT_IMAGE,i=n.DEFAULT_MAPPING,r=Bi,s=Bi,o=pn,a=ns,c=si,l=kn,u=n.DEFAULT_ANISOTROPY,f=Sr){super(),this.isTexture=!0,Object.defineProperty(this,"id",{value:wN++}),this.uuid=il(),this.name="",this.source=new ra(t),this.mipmaps=[],this.mapping=i,this.channel=0,this.wrapS=r,this.wrapT=s,this.magFilter=o,this.minFilter=a,this.anisotropy=u,this.format=c,this.internalFormat=null,this.type=l,this.offset=new gt(0,0),this.repeat=new gt(1,1),this.center=new gt(0,0),this.rotation=0,this.matrixAutoUpdate=!0,this.matrix=new Be,this.generateMipmaps=!0,this.premultiplyAlpha=!1,this.flipY=!0,this.unpackAlignment=4,this.colorSpace=f,this.userData={},this.updateRanges=[],this.version=0,this.onUpdate=null,this.renderTarget=null,this.isRenderTargetTexture=!1,this.isArrayTexture=!!(t&&t.depth&&t.depth>1),this.pmremVersion=0,this.normalized=!1}get width(){return this.source.getSize(fv).x}get height(){return this.source.getSize(fv).y}get depth(){return this.source.getSize(fv).z}get image(){return this.source.data}set image(t){this.source.data=t}updateMatrix(){this.matrix.setUvTransform(this.offset.x,this.offset.y,this.repeat.x,this.repeat.y,this.rotation,this.center.x,this.center.y)}addUpdateRange(t,i){this.updateRanges.push({start:t,count:i})}clearUpdateRanges(){this.updateRanges.length=0}clone(){return new this.constructor().copy(this)}copy(t){return this.name=t.name,this.source=t.source,this.mipmaps=t.mipmaps.slice(0),this.mapping=t.mapping,this.channel=t.channel,this.wrapS=t.wrapS,this.wrapT=t.wrapT,this.magFilter=t.magFilter,this.minFilter=t.minFilter,this.anisotropy=t.anisotropy,this.format=t.format,this.internalFormat=t.internalFormat,this.type=t.type,this.normalized=t.normalized,this.offset.copy(t.offset),this.repeat.copy(t.repeat),this.center.copy(t.center),this.rotation=t.rotation,this.matrixAutoUpdate=t.matrixAutoUpdate,this.matrix.copy(t.matrix),this.generateMipmaps=t.generateMipmaps,this.premultiplyAlpha=t.premultiplyAlpha,this.flipY=t.flipY,this.unpackAlignment=t.unpackAlignment,this.colorSpace=t.colorSpace,this.renderTarget=t.renderTarget,this.isRenderTargetTexture=t.isRenderTargetTexture,this.isArrayTexture=t.isArrayTexture,this.userData=JSON.parse(JSON.stringify(t.userData)),this.needsUpdate=!0,this}setValues(t){for(let i in t){let r=t[i];if(r===void 0){Oe(`Texture.setValues(): parameter '${i}' has value of undefined.`);continue}let s=this[i];if(s===void 0){Oe(`Texture.setValues(): property '${i}' does not exist.`);continue}s&&r&&s.isVector2&&r.isVector2||s&&r&&s.isVector3&&r.isVector3||s&&r&&s.isMatrix3&&r.isMatrix3?s.copy(r):this[i]=r}}toJSON(t){let i=t===void 0||typeof t=="string";if(!i&&t.textures[this.uuid]!==void 0)return t.textures[this.uuid];let r={metadata:{version:4.7,type:"Texture",generator:"Texture.toJSON"},uuid:this.uuid,name:this.name,image:this.source.toJSON(t).uuid,mapping:this.mapping,channel:this.channel,repeat:[this.repeat.x,this.repeat.y],offset:[this.offset.x,this.offset.y],center:[this.center.x,this.center.y],rotation:this.rotation,wrap:[this.wrapS,this.wrapT],format:this.format,internalFormat:this.internalFormat,type:this.type,normalized:this.normalized,colorSpace:this.colorSpace,minFilter:this.minFilter,magFilter:this.magFilter,anisotropy:this.anisotropy,flipY:this.flipY,generateMipmaps:this.generateMipmaps,premultiplyAlpha:this.premultiplyAlpha,unpackAlignment:this.unpackAlignment};return Object.keys(this.userData).length>0&&(r.userData=this.userData),i||(t.textures[this.uuid]=r),r}dispose(){this.dispatchEvent({type:"dispose"})}transformUv(t){if(this.mapping!==Rv)return t;if(t.applyMatrix3(this.matrix),t.x<0||t.x>1)switch(this.wrapS){case Zd:t.x=t.x-Math.floor(t.x);break;case Bi:t.x=t.x<0?0:1;break;case Jd:Math.abs(Math.floor(t.x)%2)===1?t.x=Math.ceil(t.x)-t.x:t.x=t.x-Math.floor(t.x);break}if(t.y<0||t.y>1)switch(this.wrapT){case Zd:t.y=t.y-Math.floor(t.y);break;case Bi:t.y=t.y<0?0:1;break;case Jd:Math.abs(Math.floor(t.y)%2)===1?t.y=Math.ceil(t.y)-t.y:t.y=t.y-Math.floor(t.y);break}return this.flipY&&(t.y=1-t.y),t}set needsUpdate(t){t===!0&&(this.version++,this.source.needsUpdate=!0)}set needsPMREMUpdate(t){t===!0&&this.pmremVersion++}}return n.DEFAULT_IMAGE=null,n.DEFAULT_MAPPING=Rv,n.DEFAULT_ANISOTROPY=1,n})(),kt=class n{static{n.prototype.isVector4=!0}constructor(e=0,t=0,i=0,r=1){this.x=e,this.y=t,this.z=i,this.w=r}get width(){return this.z}set width(e){this.z=e}get height(){return this.w}set height(e){this.w=e}set(e,t,i,r){return this.x=e,this.y=t,this.z=i,this.w=r,this}setScalar(e){return this.x=e,this.y=e,this.z=e,this.w=e,this}setX(e){return this.x=e,this}setY(e){return this.y=e,this}setZ(e){return this.z=e,this}setW(e){return this.w=e,this}setComponent(e,t){switch(e){case 0:this.x=t;break;case 1:this.y=t;break;case 2:this.z=t;break;case 3:this.w=t;break;default:throw new Error("index is out of range: "+e)}return this}getComponent(e){switch(e){case 0:return this.x;case 1:return this.y;case 2:return this.z;case 3:return this.w;default:throw new Error("index is out of range: "+e)}}clone(){return new this.constructor(this.x,this.y,this.z,this.w)}copy(e){return this.x=e.x,this.y=e.y,this.z=e.z,this.w=e.w!==void 0?e.w:1,this}add(e){return this.x+=e.x,this.y+=e.y,this.z+=e.z,this.w+=e.w,this}addScalar(e){return this.x+=e,this.y+=e,this.z+=e,this.w+=e,this}addVectors(e,t){return this.x=e.x+t.x,this.y=e.y+t.y,this.z=e.z+t.z,this.w=e.w+t.w,this}addScaledVector(e,t){return this.x+=e.x*t,this.y+=e.y*t,this.z+=e.z*t,this.w+=e.w*t,this}sub(e){return this.x-=e.x,this.y-=e.y,this.z-=e.z,this.w-=e.w,this}subScalar(e){return this.x-=e,this.y-=e,this.z-=e,this.w-=e,this}subVectors(e,t){return this.x=e.x-t.x,this.y=e.y-t.y,this.z=e.z-t.z,this.w=e.w-t.w,this}multiply(e){return this.x*=e.x,this.y*=e.y,this.z*=e.z,this.w*=e.w,this}multiplyScalar(e){return this.x*=e,this.y*=e,this.z*=e,this.w*=e,this}applyMatrix4(e){let t=this.x,i=this.y,r=this.z,s=this.w,o=e.elements;return this.x=o[0]*t+o[4]*i+o[8]*r+o[12]*s,this.y=o[1]*t+o[5]*i+o[9]*r+o[13]*s,this.z=o[2]*t+o[6]*i+o[10]*r+o[14]*s,this.w=o[3]*t+o[7]*i+o[11]*r+o[15]*s,this}divide(e){return this.x/=e.x,this.y/=e.y,this.z/=e.z,this.w/=e.w,this}divideScalar(e){return this.multiplyScalar(1/e)}setAxisAngleFromQuaternion(e){this.w=2*Math.acos(e.w);let t=Math.sqrt(1-e.w*e.w);return t<1e-4?(this.x=1,this.y=0,this.z=0):(this.x=e.x/t,this.y=e.y/t,this.z=e.z/t),this}setAxisAngleFromRotationMatrix(e){let t,i,r,s,c=e.elements,l=c[0],u=c[4],f=c[8],d=c[1],h=c[5],g=c[9],x=c[2],m=c[6],p=c[10];if(Math.abs(u-d)<.01&&Math.abs(f-x)<.01&&Math.abs(g-m)<.01){if(Math.abs(u+d)<.1&&Math.abs(f+x)<.1&&Math.abs(g+m)<.1&&Math.abs(l+h+p-3)<.1)return this.set(1,0,0,0),this;t=Math.PI;let w=(l+1)/2,S=(h+1)/2,D=(p+1)/2,E=(u+d)/4,A=(f+x)/4,y=(g+m)/4;return w>S&&w>D?w<.01?(i=0,r=.707106781,s=.707106781):(i=Math.sqrt(w),r=E/i,s=A/i):S>D?S<.01?(i=.707106781,r=0,s=.707106781):(r=Math.sqrt(S),i=E/r,s=y/r):D<.01?(i=.707106781,r=.707106781,s=0):(s=Math.sqrt(D),i=A/s,r=y/s),this.set(i,r,s,t),this}let b=Math.sqrt((m-g)*(m-g)+(f-x)*(f-x)+(d-u)*(d-u));return Math.abs(b)<.001&&(b=1),this.x=(m-g)/b,this.y=(f-x)/b,this.z=(d-u)/b,this.w=Math.acos((l+h+p-1)/2),this}setFromMatrixPosition(e){let t=e.elements;return this.x=t[12],this.y=t[13],this.z=t[14],this.w=t[15],this}min(e){return this.x=Math.min(this.x,e.x),this.y=Math.min(this.y,e.y),this.z=Math.min(this.z,e.z),this.w=Math.min(this.w,e.w),this}max(e){return this.x=Math.max(this.x,e.x),this.y=Math.max(this.y,e.y),this.z=Math.max(this.z,e.z),this.w=Math.max(this.w,e.w),this}clamp(e,t){return this.x=ut(this.x,e.x,t.x),this.y=ut(this.y,e.y,t.y),this.z=ut(this.z,e.z,t.z),this.w=ut(this.w,e.w,t.w),this}clampScalar(e,t){return this.x=ut(this.x,e,t),this.y=ut(this.y,e,t),this.z=ut(this.z,e,t),this.w=ut(this.w,e,t),this}clampLength(e,t){let i=this.length();return this.divideScalar(i||1).multiplyScalar(ut(i,e,t))}floor(){return this.x=Math.floor(this.x),this.y=Math.floor(this.y),this.z=Math.floor(this.z),this.w=Math.floor(this.w),this}ceil(){return this.x=Math.ceil(this.x),this.y=Math.ceil(this.y),this.z=Math.ceil(this.z),this.w=Math.ceil(this.w),this}round(){return this.x=Math.round(this.x),this.y=Math.round(this.y),this.z=Math.round(this.z),this.w=Math.round(this.w),this}roundToZero(){return this.x=Math.trunc(this.x),this.y=Math.trunc(this.y),this.z=Math.trunc(this.z),this.w=Math.trunc(this.w),this}negate(){return this.x=-this.x,this.y=-this.y,this.z=-this.z,this.w=-this.w,this}dot(e){return this.x*e.x+this.y*e.y+this.z*e.z+this.w*e.w}lengthSq(){return this.x*this.x+this.y*this.y+this.z*this.z+this.w*this.w}length(){return Math.sqrt(this.x*this.x+this.y*this.y+this.z*this.z+this.w*this.w)}manhattanLength(){return Math.abs(this.x)+Math.abs(this.y)+Math.abs(this.z)+Math.abs(this.w)}normalize(){return this.divideScalar(this.length()||1)}setLength(e){return this.normalize().multiplyScalar(e)}lerp(e,t){return this.x+=(e.x-this.x)*t,this.y+=(e.y-this.y)*t,this.z+=(e.z-this.z)*t,this.w+=(e.w-this.w)*t,this}lerpVectors(e,t,i){return this.x=e.x+(t.x-e.x)*i,this.y=e.y+(t.y-e.y)*i,this.z=e.z+(t.z-e.z)*i,this.w=e.w+(t.w-e.w)*i,this}equals(e){return e.x===this.x&&e.y===this.y&&e.z===this.z&&e.w===this.w}fromArray(e,t=0){return this.x=e[t],this.y=e[t+1],this.z=e[t+2],this.w=e[t+3],this}toArray(e=[],t=0){return e[t]=this.x,e[t+1]=this.y,e[t+2]=this.z,e[t+3]=this.w,e}fromBufferAttribute(e,t){return this.x=e.getX(t),this.y=e.getY(t),this.z=e.getZ(t),this.w=e.getW(t),this}random(){return this.x=Math.random(),this.y=Math.random(),this.z=Math.random(),this.w=Math.random(),this}*[Symbol.iterator](){yield this.x,yield this.y,yield this.z,yield this.w}},nf=class extends Hi{constructor(e=1,t=1,i={}){super(),i=Object.assign({generateMipmaps:!1,internalFormat:null,minFilter:pn,depthBuffer:!0,stencilBuffer:!1,resolveDepthBuffer:!0,resolveStencilBuffer:!0,depthTexture:null,samples:0,count:1,depth:1,multiview:!1},i),this.isRenderTarget=!0,this.width=e,this.height=t,this.depth=i.depth,this.scissor=new kt(0,0,e,t),this.scissorTest=!1,this.viewport=new kt(0,0,e,t),this.textures=[];let r={width:e,height:t,depth:i.depth},s=new Er(r),o=i.count;for(let a=0;a<o;a++)this.textures[a]=s.clone(),this.textures[a].isRenderTargetTexture=!0,this.textures[a].renderTarget=this;this._setTextureOptions(i),this.depthBuffer=i.depthBuffer,this.stencilBuffer=i.stencilBuffer,this.resolveDepthBuffer=i.resolveDepthBuffer,this.resolveStencilBuffer=i.resolveStencilBuffer,this._depthTexture=null,this.depthTexture=i.depthTexture,this.samples=i.samples,this.multiview=i.multiview}_setTextureOptions(e={}){let t={minFilter:pn,generateMipmaps:!1,flipY:!1,internalFormat:null};e.mapping!==void 0&&(t.mapping=e.mapping),e.wrapS!==void 0&&(t.wrapS=e.wrapS),e.wrapT!==void 0&&(t.wrapT=e.wrapT),e.wrapR!==void 0&&(t.wrapR=e.wrapR),e.magFilter!==void 0&&(t.magFilter=e.magFilter),e.minFilter!==void 0&&(t.minFilter=e.minFilter),e.format!==void 0&&(t.format=e.format),e.type!==void 0&&(t.type=e.type),e.anisotropy!==void 0&&(t.anisotropy=e.anisotropy),e.colorSpace!==void 0&&(t.colorSpace=e.colorSpace),e.flipY!==void 0&&(t.flipY=e.flipY),e.generateMipmaps!==void 0&&(t.generateMipmaps=e.generateMipmaps),e.internalFormat!==void 0&&(t.internalFormat=e.internalFormat);for(let i=0;i<this.textures.length;i++)this.textures[i].setValues(t)}get texture(){return this.textures[0]}set texture(e){this.textures[0]=e}set depthTexture(e){this._depthTexture!==null&&(this._depthTexture.renderTarget=null),e!==null&&(e.renderTarget=this),this._depthTexture=e}get depthTexture(){return this._depthTexture}setSize(e,t,i=1){if(this.width!==e||this.height!==t||this.depth!==i){this.width=e,this.height=t,this.depth=i;for(let r=0,s=this.textures.length;r<s;r++)this.textures[r].image.width=e,this.textures[r].image.height=t,this.textures[r].image.depth=i,this.textures[r].isData3DTexture!==!0&&(this.textures[r].isArrayTexture=this.textures[r].image.depth>1);this.dispose()}this.viewport.set(0,0,e,t),this.scissor.set(0,0,e,t)}clone(){return new this.constructor().copy(this)}copy(e){this.width=e.width,this.height=e.height,this.depth=e.depth,this.scissor.copy(e.scissor),this.scissorTest=e.scissorTest,this.viewport.copy(e.viewport),this.textures.length=0;for(let t=0,i=e.textures.length;t<i;t++){this.textures[t]=e.textures[t].clone(),this.textures[t].isRenderTargetTexture=!0,this.textures[t].renderTarget=this;let r=Object.assign({},e.textures[t].image);this.textures[t].source=new ra(r)}return this.depthBuffer=e.depthBuffer,this.stencilBuffer=e.stencilBuffer,this.resolveDepthBuffer=e.resolveDepthBuffer,this.resolveStencilBuffer=e.resolveStencilBuffer,e.depthTexture!==null&&(this.depthTexture=e.depthTexture.clone()),this.samples=e.samples,this.multiview=e.multiview,this}dispose(){this.dispatchEvent({type:"dispose"})}},qn=class extends nf{constructor(e=1,t=1,i={}){super(e,t,i),this.isWebGLRenderTarget=!0}},Pc=class extends Er{constructor(e=null,t=1,i=1,r=1){super(null),this.isDataArrayTexture=!0,this.image={data:e,width:t,height:i,depth:r},this.magFilter=ln,this.minFilter=ln,this.wrapR=Bi,this.generateMipmaps=!1,this.flipY=!1,this.unpackAlignment=1,this.layerUpdates=new Set}addLayerUpdate(e){this.layerUpdates.add(e)}clearLayerUpdates(){this.layerUpdates.clear()}};var rf=class extends Er{constructor(e=null,t=1,i=1,r=1){super(null),this.isData3DTexture=!0,this.image={data:e,width:t,height:i,depth:r},this.magFilter=ln,this.minFilter=ln,this.wrapR=Bi,this.generateMipmaps=!1,this.flipY=!1,this.unpackAlignment=1}};var Lt=class n{static{n.prototype.isMatrix4=!0}constructor(e,t,i,r,s,o,a,c,l,u,f,d,h,g,x,m){this.elements=[1,0,0,0,0,1,0,0,0,0,1,0,0,0,0,1],e!==void 0&&this.set(e,t,i,r,s,o,a,c,l,u,f,d,h,g,x,m)}set(e,t,i,r,s,o,a,c,l,u,f,d,h,g,x,m){let p=this.elements;return p[0]=e,p[4]=t,p[8]=i,p[12]=r,p[1]=s,p[5]=o,p[9]=a,p[13]=c,p[2]=l,p[6]=u,p[10]=f,p[14]=d,p[3]=h,p[7]=g,p[11]=x,p[15]=m,this}identity(){return this.set(1,0,0,0,0,1,0,0,0,0,1,0,0,0,0,1),this}clone(){return new n().fromArray(this.elements)}copy(e){let t=this.elements,i=e.elements;return t[0]=i[0],t[1]=i[1],t[2]=i[2],t[3]=i[3],t[4]=i[4],t[5]=i[5],t[6]=i[6],t[7]=i[7],t[8]=i[8],t[9]=i[9],t[10]=i[10],t[11]=i[11],t[12]=i[12],t[13]=i[13],t[14]=i[14],t[15]=i[15],this}copyPosition(e){let t=this.elements,i=e.elements;return t[12]=i[12],t[13]=i[13],t[14]=i[14],this}setFromMatrix3(e){let t=e.elements;return this.set(t[0],t[3],t[6],0,t[1],t[4],t[7],0,t[2],t[5],t[8],0,0,0,0,1),this}extractBasis(e,t,i){return this.determinant()===0?(e.set(1,0,0),t.set(0,1,0),i.set(0,0,1),this):(e.setFromMatrixColumn(this,0),t.setFromMatrixColumn(this,1),i.setFromMatrixColumn(this,2),this)}makeBasis(e,t,i){return this.set(e.x,t.x,i.x,0,e.y,t.y,i.y,0,e.z,t.z,i.z,0,0,0,0,1),this}extractRotation(e){if(e.determinant()===0)return this.identity();let t=this.elements,i=e.elements,r=1/jo.setFromMatrixColumn(e,0).length(),s=1/jo.setFromMatrixColumn(e,1).length(),o=1/jo.setFromMatrixColumn(e,2).length();return t[0]=i[0]*r,t[1]=i[1]*r,t[2]=i[2]*r,t[3]=0,t[4]=i[4]*s,t[5]=i[5]*s,t[6]=i[6]*s,t[7]=0,t[8]=i[8]*o,t[9]=i[9]*o,t[10]=i[10]*o,t[11]=0,t[12]=0,t[13]=0,t[14]=0,t[15]=1,this}makeRotationFromEuler(e){let t=this.elements,i=e.x,r=e.y,s=e.z,o=Math.cos(i),a=Math.sin(i),c=Math.cos(r),l=Math.sin(r),u=Math.cos(s),f=Math.sin(s);if(e.order==="XYZ"){let d=o*u,h=o*f,g=a*u,x=a*f;t[0]=c*u,t[4]=-c*f,t[8]=l,t[1]=h+g*l,t[5]=d-x*l,t[9]=-a*c,t[2]=x-d*l,t[6]=g+h*l,t[10]=o*c}else if(e.order==="YXZ"){let d=c*u,h=c*f,g=l*u,x=l*f;t[0]=d+x*a,t[4]=g*a-h,t[8]=o*l,t[1]=o*f,t[5]=o*u,t[9]=-a,t[2]=h*a-g,t[6]=x+d*a,t[10]=o*c}else if(e.order==="ZXY"){let d=c*u,h=c*f,g=l*u,x=l*f;t[0]=d-x*a,t[4]=-o*f,t[8]=g+h*a,t[1]=h+g*a,t[5]=o*u,t[9]=x-d*a,t[2]=-o*l,t[6]=a,t[10]=o*c}else if(e.order==="ZYX"){let d=o*u,h=o*f,g=a*u,x=a*f;t[0]=c*u,t[4]=g*l-h,t[8]=d*l+x,t[1]=c*f,t[5]=x*l+d,t[9]=h*l-g,t[2]=-l,t[6]=a*c,t[10]=o*c}else if(e.order==="YZX"){let d=o*c,h=o*l,g=a*c,x=a*l;t[0]=c*u,t[4]=x-d*f,t[8]=g*f+h,t[1]=f,t[5]=o*u,t[9]=-a*u,t[2]=-l*u,t[6]=h*f+g,t[10]=d-x*f}else if(e.order==="XZY"){let d=o*c,h=o*l,g=a*c,x=a*l;t[0]=c*u,t[4]=-f,t[8]=l*u,t[1]=d*f+x,t[5]=o*u,t[9]=h*f-g,t[2]=g*f-h,t[6]=a*u,t[10]=x*f+d}return t[3]=0,t[7]=0,t[11]=0,t[12]=0,t[13]=0,t[14]=0,t[15]=1,this}makeRotationFromQuaternion(e){return this.compose(CN,e,TN)}lookAt(e,t,i){let r=this.elements;return jn.subVectors(e,t),jn.lengthSq()===0&&(jn.z=1),jn.normalize(),Hr.crossVectors(i,jn),Hr.lengthSq()===0&&(Math.abs(i.z)===1?jn.x+=1e-4:jn.z+=1e-4,jn.normalize(),Hr.crossVectors(i,jn)),Hr.normalize(),yd.crossVectors(jn,Hr),r[0]=Hr.x,r[4]=yd.x,r[8]=jn.x,r[1]=Hr.y,r[5]=yd.y,r[9]=jn.y,r[2]=Hr.z,r[6]=yd.z,r[10]=jn.z,this}multiply(e){return this.multiplyMatrices(this,e)}premultiply(e){return this.multiplyMatrices(e,this)}multiplyMatrices(e,t){let i=e.elements,r=t.elements,s=this.elements,o=i[0],a=i[4],c=i[8],l=i[12],u=i[1],f=i[5],d=i[9],h=i[13],g=i[2],x=i[6],m=i[10],p=i[14],b=i[3],w=i[7],S=i[11],D=i[15],E=r[0],A=r[4],y=r[8],C=r[12],P=r[1],T=r[5],F=r[9],G=r[13],W=r[2],N=r[6],H=r[10],U=r[14],ee=r[3],te=r[7],he=r[11],Se=r[15];return s[0]=o*E+a*P+c*W+l*ee,s[4]=o*A+a*T+c*N+l*te,s[8]=o*y+a*F+c*H+l*he,s[12]=o*C+a*G+c*U+l*Se,s[1]=u*E+f*P+d*W+h*ee,s[5]=u*A+f*T+d*N+h*te,s[9]=u*y+f*F+d*H+h*he,s[13]=u*C+f*G+d*U+h*Se,s[2]=g*E+x*P+m*W+p*ee,s[6]=g*A+x*T+m*N+p*te,s[10]=g*y+x*F+m*H+p*he,s[14]=g*C+x*G+m*U+p*Se,s[3]=b*E+w*P+S*W+D*ee,s[7]=b*A+w*T+S*N+D*te,s[11]=b*y+w*F+S*H+D*he,s[15]=b*C+w*G+S*U+D*Se,this}multiplyScalar(e){let t=this.elements;return t[0]*=e,t[4]*=e,t[8]*=e,t[12]*=e,t[1]*=e,t[5]*=e,t[9]*=e,t[13]*=e,t[2]*=e,t[6]*=e,t[10]*=e,t[14]*=e,t[3]*=e,t[7]*=e,t[11]*=e,t[15]*=e,this}determinant(){let e=this.elements,t=e[0],i=e[4],r=e[8],s=e[12],o=e[1],a=e[5],c=e[9],l=e[13],u=e[2],f=e[6],d=e[10],h=e[14],g=e[3],x=e[7],m=e[11],p=e[15],b=c*h-l*d,w=a*h-l*f,S=a*d-c*f,D=o*h-l*u,E=o*d-c*u,A=o*f-a*u;return t*(x*b-m*w+p*S)-i*(g*b-m*D+p*E)+r*(g*w-x*D+p*A)-s*(g*S-x*E+m*A)}transpose(){let e=this.elements,t;return t=e[1],e[1]=e[4],e[4]=t,t=e[2],e[2]=e[8],e[8]=t,t=e[6],e[6]=e[9],e[9]=t,t=e[3],e[3]=e[12],e[12]=t,t=e[7],e[7]=e[13],e[13]=t,t=e[11],e[11]=e[14],e[14]=t,this}setPosition(e,t,i){let r=this.elements;return e.isVector3?(r[12]=e.x,r[13]=e.y,r[14]=e.z):(r[12]=e,r[13]=t,r[14]=i),this}invert(){let e=this.elements,t=e[0],i=e[1],r=e[2],s=e[3],o=e[4],a=e[5],c=e[6],l=e[7],u=e[8],f=e[9],d=e[10],h=e[11],g=e[12],x=e[13],m=e[14],p=e[15],b=t*a-i*o,w=t*c-r*o,S=t*l-s*o,D=i*c-r*a,E=i*l-s*a,A=r*l-s*c,y=u*x-f*g,C=u*m-d*g,P=u*p-h*g,T=f*m-d*x,F=f*p-h*x,G=d*p-h*m,W=b*G-w*F+S*T+D*P-E*C+A*y;if(W===0)return this.set(0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0);let N=1/W;return e[0]=(a*G-c*F+l*T)*N,e[1]=(r*F-i*G-s*T)*N,e[2]=(x*A-m*E+p*D)*N,e[3]=(d*E-f*A-h*D)*N,e[4]=(c*P-o*G-l*C)*N,e[5]=(t*G-r*P+s*C)*N,e[6]=(m*S-g*A-p*w)*N,e[7]=(u*A-d*S+h*w)*N,e[8]=(o*F-a*P+l*y)*N,e[9]=(i*P-t*F-s*y)*N,e[10]=(g*E-x*S+p*b)*N,e[11]=(f*S-u*E-h*b)*N,e[12]=(a*C-o*T-c*y)*N,e[13]=(t*T-i*C+r*y)*N,e[14]=(x*w-g*D-m*b)*N,e[15]=(u*D-f*w+d*b)*N,this}scale(e){let t=this.elements,i=e.x,r=e.y,s=e.z;return t[0]*=i,t[4]*=r,t[8]*=s,t[1]*=i,t[5]*=r,t[9]*=s,t[2]*=i,t[6]*=r,t[10]*=s,t[3]*=i,t[7]*=r,t[11]*=s,this}getMaxScaleOnAxis(){let e=this.elements,t=e[0]*e[0]+e[1]*e[1]+e[2]*e[2],i=e[4]*e[4]+e[5]*e[5]+e[6]*e[6],r=e[8]*e[8]+e[9]*e[9]+e[10]*e[10];return Math.sqrt(Math.max(t,i,r))}makeTranslation(e,t,i){return e.isVector3?this.set(1,0,0,e.x,0,1,0,e.y,0,0,1,e.z,0,0,0,1):this.set(1,0,0,e,0,1,0,t,0,0,1,i,0,0,0,1),this}makeRotationX(e){let t=Math.cos(e),i=Math.sin(e);return this.set(1,0,0,0,0,t,-i,0,0,i,t,0,0,0,0,1),this}makeRotationY(e){let t=Math.cos(e),i=Math.sin(e);return this.set(t,0,i,0,0,1,0,0,-i,0,t,0,0,0,0,1),this}makeRotationZ(e){let t=Math.cos(e),i=Math.sin(e);return this.set(t,-i,0,0,i,t,0,0,0,0,1,0,0,0,0,1),this}makeRotationAxis(e,t){let i=Math.cos(t),r=Math.sin(t),s=1-i,o=e.x,a=e.y,c=e.z,l=s*o,u=s*a;return this.set(l*o+i,l*a-r*c,l*c+r*a,0,l*a+r*c,u*a+i,u*c-r*o,0,l*c-r*a,u*c+r*o,s*c*c+i,0,0,0,0,1),this}makeScale(e,t,i){return this.set(e,0,0,0,0,t,0,0,0,0,i,0,0,0,0,1),this}makeShear(e,t,i,r,s,o){return this.set(1,i,s,0,e,1,o,0,t,r,1,0,0,0,0,1),this}compose(e,t,i){let r=this.elements,s=t._x,o=t._y,a=t._z,c=t._w,l=s+s,u=o+o,f=a+a,d=s*l,h=s*u,g=s*f,x=o*u,m=o*f,p=a*f,b=c*l,w=c*u,S=c*f,D=i.x,E=i.y,A=i.z;return r[0]=(1-(x+p))*D,r[1]=(h+S)*D,r[2]=(g-w)*D,r[3]=0,r[4]=(h-S)*E,r[5]=(1-(d+p))*E,r[6]=(m+b)*E,r[7]=0,r[8]=(g+w)*A,r[9]=(m-b)*A,r[10]=(1-(d+x))*A,r[11]=0,r[12]=e.x,r[13]=e.y,r[14]=e.z,r[15]=1,this}decompose(e,t,i){let r=this.elements;e.x=r[12],e.y=r[13],e.z=r[14];let s=this.determinant();if(s===0)return i.set(1,1,1),t.identity(),this;let o=jo.set(r[0],r[1],r[2]).length(),a=jo.set(r[4],r[5],r[6]).length(),c=jo.set(r[8],r[9],r[10]).length();s<0&&(o=-o),yi.copy(this);let l=1/o,u=1/a,f=1/c;return yi.elements[0]*=l,yi.elements[1]*=l,yi.elements[2]*=l,yi.elements[4]*=u,yi.elements[5]*=u,yi.elements[6]*=u,yi.elements[8]*=f,yi.elements[9]*=f,yi.elements[10]*=f,t.setFromRotationMatrix(yi),i.x=o,i.y=a,i.z=c,this}makePerspective(e,t,i,r,s,o,a=Mi,c=!1){let l=this.elements,u=2*s/(t-e),f=2*s/(i-r),d=(t+e)/(t-e),h=(i+r)/(i-r),g,x;if(c)g=s/(o-s),x=o*s/(o-s);else if(a===Mi)g=-(o+s)/(o-s),x=-2*o*s/(o-s);else if(a===na)g=-o/(o-s),x=-o*s/(o-s);else throw new Error("THREE.Matrix4.makePerspective(): Invalid coordinate system: "+a);return l[0]=u,l[4]=0,l[8]=d,l[12]=0,l[1]=0,l[5]=f,l[9]=h,l[13]=0,l[2]=0,l[6]=0,l[10]=g,l[14]=x,l[3]=0,l[7]=0,l[11]=-1,l[15]=0,this}makeOrthographic(e,t,i,r,s,o,a=Mi,c=!1){let l=this.elements,u=2/(t-e),f=2/(i-r),d=-(t+e)/(t-e),h=-(i+r)/(i-r),g,x;if(c)g=1/(o-s),x=o/(o-s);else if(a===Mi)g=-2/(o-s),x=-(o+s)/(o-s);else if(a===na)g=-1/(o-s),x=-s/(o-s);else throw new Error("THREE.Matrix4.makeOrthographic(): Invalid coordinate system: "+a);return l[0]=u,l[4]=0,l[8]=0,l[12]=d,l[1]=0,l[5]=f,l[9]=0,l[13]=h,l[2]=0,l[6]=0,l[10]=g,l[14]=x,l[3]=0,l[7]=0,l[11]=0,l[15]=1,this}equals(e){let t=this.elements,i=e.elements;for(let r=0;r<16;r++)if(t[r]!==i[r])return!1;return!0}fromArray(e,t=0){for(let i=0;i<16;i++)this.elements[i]=e[i+t];return this}toArray(e=[],t=0){let i=this.elements;return e[t]=i[0],e[t+1]=i[1],e[t+2]=i[2],e[t+3]=i[3],e[t+4]=i[4],e[t+5]=i[5],e[t+6]=i[6],e[t+7]=i[7],e[t+8]=i[8],e[t+9]=i[9],e[t+10]=i[10],e[t+11]=i[11],e[t+12]=i[12],e[t+13]=i[13],e[t+14]=i[14],e[t+15]=i[15],e}},jo=new k,yi=new Lt,CN=new k(0,0,0),TN=new k(1,1,1),Hr=new k,yd=new k,jn=new k,Kb=new Lt,Qb=new zi,sa=(()=>{class n{constructor(t=0,i=0,r=0,s=n.DEFAULT_ORDER){this.isEuler=!0,this._x=t,this._y=i,this._z=r,this._order=s}get x(){return this._x}set x(t){this._x=t,this._onChangeCallback()}get y(){return this._y}set y(t){this._y=t,this._onChangeCallback()}get z(){return this._z}set z(t){this._z=t,this._onChangeCallback()}get order(){return this._order}set order(t){this._order=t,this._onChangeCallback()}set(t,i,r,s=this._order){return this._x=t,this._y=i,this._z=r,this._order=s,this._onChangeCallback(),this}clone(){return new this.constructor(this._x,this._y,this._z,this._order)}copy(t){return this._x=t._x,this._y=t._y,this._z=t._z,this._order=t._order,this._onChangeCallback(),this}setFromRotationMatrix(t,i=this._order,r=!0){let s=t.elements,o=s[0],a=s[4],c=s[8],l=s[1],u=s[5],f=s[9],d=s[2],h=s[6],g=s[10];switch(i){case"XYZ":this._y=Math.asin(ut(c,-1,1)),Math.abs(c)<.9999999?(this._x=Math.atan2(-f,g),this._z=Math.atan2(-a,o)):(this._x=Math.atan2(h,u),this._z=0);break;case"YXZ":this._x=Math.asin(-ut(f,-1,1)),Math.abs(f)<.9999999?(this._y=Math.atan2(c,g),this._z=Math.atan2(l,u)):(this._y=Math.atan2(-d,o),this._z=0);break;case"ZXY":this._x=Math.asin(ut(h,-1,1)),Math.abs(h)<.9999999?(this._y=Math.atan2(-d,g),this._z=Math.atan2(-a,u)):(this._y=0,this._z=Math.atan2(l,o));break;case"ZYX":this._y=Math.asin(-ut(d,-1,1)),Math.abs(d)<.9999999?(this._x=Math.atan2(h,g),this._z=Math.atan2(l,o)):(this._x=0,this._z=Math.atan2(-a,u));break;case"YZX":this._z=Math.asin(ut(l,-1,1)),Math.abs(l)<.9999999?(this._x=Math.atan2(-f,u),this._y=Math.atan2(-d,o)):(this._x=0,this._y=Math.atan2(c,g));break;case"XZY":this._z=Math.asin(-ut(a,-1,1)),Math.abs(a)<.9999999?(this._x=Math.atan2(h,u),this._y=Math.atan2(c,o)):(this._x=Math.atan2(-f,g),this._y=0);break;default:Oe("Euler: .setFromRotationMatrix() encountered an unknown order: "+i)}return this._order=i,r===!0&&this._onChangeCallback(),this}setFromQuaternion(t,i,r){return Kb.makeRotationFromQuaternion(t),this.setFromRotationMatrix(Kb,i,r)}setFromVector3(t,i=this._order){return this.set(t.x,t.y,t.z,i)}reorder(t){return Qb.setFromEuler(this),this.setFromQuaternion(Qb,t)}equals(t){return t._x===this._x&&t._y===this._y&&t._z===this._z&&t._order===this._order}fromArray(t){return this._x=t[0],this._y=t[1],this._z=t[2],t[3]!==void 0&&(this._order=t[3]),this._onChangeCallback(),this}toArray(t=[],i=0){return t[i]=this._x,t[i+1]=this._y,t[i+2]=this._z,t[i+3]=this._order,t}_onChange(t){return this._onChangeCallback=t,this}_onChangeCallback(){}*[Symbol.iterator](){yield this._x,yield this._y,yield this._z,yield this._order}}return n.DEFAULT_ORDER="XYZ",n})(),Oc=class{constructor(){this.mask=1}set(e){this.mask=(1<<e|0)>>>0}enable(e){this.mask|=1<<e|0}enableAll(){this.mask=-1}toggle(e){this.mask^=1<<e|0}disable(e){this.mask&=~(1<<e|0)}disableAll(){this.mask=0}test(e){return(this.mask&e.mask)!==0}isEnabled(e){return(this.mask&(1<<e|0))!==0}},DN=0,eS=new k,Wo=new zi,hr=new Lt,_d=new k,wc=new k,AN=new k,IN=new zi,tS=new k(1,0,0),nS=new k(0,1,0),iS=new k(0,0,1),rS={type:"added"},RN={type:"removed"},$o={type:"childadded",child:null},hv={type:"childremoved",child:null},bi=(()=>{class n extends Hi{constructor(){super(),this.isObject3D=!0,Object.defineProperty(this,"id",{value:DN++}),this.uuid=il(),this.name="",this.type="Object3D",this.parent=null,this.children=[],this.up=n.DEFAULT_UP.clone();let t=new k,i=new sa,r=new zi,s=new k(1,1,1);function o(){r.setFromEuler(i,!1)}function a(){i.setFromQuaternion(r,void 0,!1)}i._onChange(o),r._onChange(a),Object.defineProperties(this,{position:{configurable:!0,enumerable:!0,value:t},rotation:{configurable:!0,enumerable:!0,value:i},quaternion:{configurable:!0,enumerable:!0,value:r},scale:{configurable:!0,enumerable:!0,value:s},modelViewMatrix:{value:new Lt},normalMatrix:{value:new Be}}),this.matrix=new Lt,this.matrixWorld=new Lt,this.matrixAutoUpdate=n.DEFAULT_MATRIX_AUTO_UPDATE,this.matrixWorldAutoUpdate=n.DEFAULT_MATRIX_WORLD_AUTO_UPDATE,this.matrixWorldNeedsUpdate=!1,this.layers=new Oc,this.visible=!0,this.castShadow=!1,this.receiveShadow=!1,this.frustumCulled=!0,this.renderOrder=0,this.animations=[],this.customDepthMaterial=void 0,this.customDistanceMaterial=void 0,this.static=!1,this.userData={},this.pivot=null}onBeforeShadow(){}onAfterShadow(){}onBeforeRender(){}onAfterRender(){}applyMatrix4(t){this.matrixAutoUpdate&&this.updateMatrix(),this.matrix.premultiply(t),this.matrix.decompose(this.position,this.quaternion,this.scale)}applyQuaternion(t){return this.quaternion.premultiply(t),this}setRotationFromAxisAngle(t,i){this.quaternion.setFromAxisAngle(t,i)}setRotationFromEuler(t){this.quaternion.setFromEuler(t,!0)}setRotationFromMatrix(t){this.quaternion.setFromRotationMatrix(t)}setRotationFromQuaternion(t){this.quaternion.copy(t)}rotateOnAxis(t,i){return Wo.setFromAxisAngle(t,i),this.quaternion.multiply(Wo),this}rotateOnWorldAxis(t,i){return Wo.setFromAxisAngle(t,i),this.quaternion.premultiply(Wo),this}rotateX(t){return this.rotateOnAxis(tS,t)}rotateY(t){return this.rotateOnAxis(nS,t)}rotateZ(t){return this.rotateOnAxis(iS,t)}translateOnAxis(t,i){return eS.copy(t).applyQuaternion(this.quaternion),this.position.add(eS.multiplyScalar(i)),this}translateX(t){return this.translateOnAxis(tS,t)}translateY(t){return this.translateOnAxis(nS,t)}translateZ(t){return this.translateOnAxis(iS,t)}localToWorld(t){return this.updateWorldMatrix(!0,!1),t.applyMatrix4(this.matrixWorld)}worldToLocal(t){return this.updateWorldMatrix(!0,!1),t.applyMatrix4(hr.copy(this.matrixWorld).invert())}lookAt(t,i,r){t.isVector3?_d.copy(t):_d.set(t,i,r);let s=this.parent;this.updateWorldMatrix(!0,!1),wc.setFromMatrixPosition(this.matrixWorld),this.isCamera||this.isLight?hr.lookAt(wc,_d,this.up):hr.lookAt(_d,wc,this.up),this.quaternion.setFromRotationMatrix(hr),s&&(hr.extractRotation(s.matrixWorld),Wo.setFromRotationMatrix(hr),this.quaternion.premultiply(Wo.invert()))}add(t){if(arguments.length>1){for(let i=0;i<arguments.length;i++)this.add(arguments[i]);return this}return t===this?(Le("Object3D.add: object can't be added as a child of itself.",t),this):(t&&t.isObject3D?(t.removeFromParent(),t.parent=this,this.children.push(t),t.dispatchEvent(rS),$o.child=t,this.dispatchEvent($o),$o.child=null):Le("Object3D.add: object not an instance of THREE.Object3D.",t),this)}remove(t){if(arguments.length>1){for(let r=0;r<arguments.length;r++)this.remove(arguments[r]);return this}let i=this.children.indexOf(t);return i!==-1&&(t.parent=null,this.children.splice(i,1),t.dispatchEvent(RN),hv.child=t,this.dispatchEvent(hv),hv.child=null),this}removeFromParent(){let t=this.parent;return t!==null&&t.remove(this),this}clear(){return this.remove(...this.children)}attach(t){return this.updateWorldMatrix(!0,!1),hr.copy(this.matrixWorld).invert(),t.parent!==null&&(t.parent.updateWorldMatrix(!0,!1),hr.multiply(t.parent.matrixWorld)),t.applyMatrix4(hr),t.removeFromParent(),t.parent=this,this.children.push(t),t.updateWorldMatrix(!1,!0),t.dispatchEvent(rS),$o.child=t,this.dispatchEvent($o),$o.child=null,this}getObjectById(t){return this.getObjectByProperty("id",t)}getObjectByName(t){return this.getObjectByProperty("name",t)}getObjectByProperty(t,i){if(this[t]===i)return this;for(let r=0,s=this.children.length;r<s;r++){let a=this.children[r].getObjectByProperty(t,i);if(a!==void 0)return a}}getObjectsByProperty(t,i,r=[]){this[t]===i&&r.push(this);let s=this.children;for(let o=0,a=s.length;o<a;o++)s[o].getObjectsByProperty(t,i,r);return r}getWorldPosition(t){return this.updateWorldMatrix(!0,!1),t.setFromMatrixPosition(this.matrixWorld)}getWorldQuaternion(t){return this.updateWorldMatrix(!0,!1),this.matrixWorld.decompose(wc,t,AN),t}getWorldScale(t){return this.updateWorldMatrix(!0,!1),this.matrixWorld.decompose(wc,IN,t),t}getWorldDirection(t){this.updateWorldMatrix(!0,!1);let i=this.matrixWorld.elements;return t.set(i[8],i[9],i[10]).normalize()}raycast(){}traverse(t){t(this);let i=this.children;for(let r=0,s=i.length;r<s;r++)i[r].traverse(t)}traverseVisible(t){if(this.visible===!1)return;t(this);let i=this.children;for(let r=0,s=i.length;r<s;r++)i[r].traverseVisible(t)}traverseAncestors(t){let i=this.parent;i!==null&&(t(i),i.traverseAncestors(t))}updateMatrix(){this.matrix.compose(this.position,this.quaternion,this.scale);let t=this.pivot;if(t!==null){let i=t.x,r=t.y,s=t.z,o=this.matrix.elements;o[12]+=i-o[0]*i-o[4]*r-o[8]*s,o[13]+=r-o[1]*i-o[5]*r-o[9]*s,o[14]+=s-o[2]*i-o[6]*r-o[10]*s}this.matrixWorldNeedsUpdate=!0}updateMatrixWorld(t){this.matrixAutoUpdate&&this.updateMatrix(),(this.matrixWorldNeedsUpdate||t)&&(this.matrixWorldAutoUpdate===!0&&(this.parent===null?this.matrixWorld.copy(this.matrix):this.matrixWorld.multiplyMatrices(this.parent.matrixWorld,this.matrix)),this.matrixWorldNeedsUpdate=!1,t=!0);let i=this.children;for(let r=0,s=i.length;r<s;r++)i[r].updateMatrixWorld(t)}updateWorldMatrix(t,i){let r=this.parent;if(t===!0&&r!==null&&r.updateWorldMatrix(!0,!1),this.matrixAutoUpdate&&this.updateMatrix(),this.matrixWorldAutoUpdate===!0&&(this.parent===null?this.matrixWorld.copy(this.matrix):this.matrixWorld.multiplyMatrices(this.parent.matrixWorld,this.matrix)),i===!0){let s=this.children;for(let o=0,a=s.length;o<a;o++)s[o].updateWorldMatrix(!1,!0)}}toJSON(t){let i=t===void 0||typeof t=="string",r={};i&&(t={geometries:{},materials:{},textures:{},images:{},shapes:{},skeletons:{},animations:{},nodes:{}},r.metadata={version:4.7,type:"Object",generator:"Object3D.toJSON"});let s={};s.uuid=this.uuid,s.type=this.type,this.name!==""&&(s.name=this.name),this.castShadow===!0&&(s.castShadow=!0),this.receiveShadow===!0&&(s.receiveShadow=!0),this.visible===!1&&(s.visible=!1),this.frustumCulled===!1&&(s.frustumCulled=!1),this.renderOrder!==0&&(s.renderOrder=this.renderOrder),this.static!==!1&&(s.static=this.static),Object.keys(this.userData).length>0&&(s.userData=this.userData),s.layers=this.layers.mask,s.matrix=this.matrix.toArray(),s.up=this.up.toArray(),this.pivot!==null&&(s.pivot=this.pivot.toArray()),this.matrixAutoUpdate===!1&&(s.matrixAutoUpdate=!1),this.morphTargetDictionary!==void 0&&(s.morphTargetDictionary=Object.assign({},this.morphTargetDictionary)),this.morphTargetInfluences!==void 0&&(s.morphTargetInfluences=this.morphTargetInfluences.slice()),this.isInstancedMesh&&(s.type="InstancedMesh",s.count=this.count,s.instanceMatrix=this.instanceMatrix.toJSON(),this.instanceColor!==null&&(s.instanceColor=this.instanceColor.toJSON())),this.isBatchedMesh&&(s.type="BatchedMesh",s.perObjectFrustumCulled=this.perObjectFrustumCulled,s.sortObjects=this.sortObjects,s.drawRanges=this._drawRanges,s.reservedRanges=this._reservedRanges,s.geometryInfo=this._geometryInfo.map(c=>tt(le({},c),{boundingBox:c.boundingBox?c.boundingBox.toJSON():void 0,boundingSphere:c.boundingSphere?c.boundingSphere.toJSON():void 0})),s.instanceInfo=this._instanceInfo.map(c=>le({},c)),s.availableInstanceIds=this._availableInstanceIds.slice(),s.availableGeometryIds=this._availableGeometryIds.slice(),s.nextIndexStart=this._nextIndexStart,s.nextVertexStart=this._nextVertexStart,s.geometryCount=this._geometryCount,s.maxInstanceCount=this._maxInstanceCount,s.maxVertexCount=this._maxVertexCount,s.maxIndexCount=this._maxIndexCount,s.geometryInitialized=this._geometryInitialized,s.matricesTexture=this._matricesTexture.toJSON(t),s.indirectTexture=this._indirectTexture.toJSON(t),this._colorsTexture!==null&&(s.colorsTexture=this._colorsTexture.toJSON(t)),this.boundingSphere!==null&&(s.boundingSphere=this.boundingSphere.toJSON()),this.boundingBox!==null&&(s.boundingBox=this.boundingBox.toJSON()));function o(c,l){return c[l.uuid]===void 0&&(c[l.uuid]=l.toJSON(t)),l.uuid}if(this.isScene)this.background&&(this.background.isColor?s.background=this.background.toJSON():this.background.isTexture&&(s.background=this.background.toJSON(t).uuid)),this.environment&&this.environment.isTexture&&this.environment.isRenderTargetTexture!==!0&&(s.environment=this.environment.toJSON(t).uuid);else if(this.isMesh||this.isLine||this.isPoints){s.geometry=o(t.geometries,this.geometry);let c=this.geometry.parameters;if(c!==void 0&&c.shapes!==void 0){let l=c.shapes;if(Array.isArray(l))for(let u=0,f=l.length;u<f;u++){let d=l[u];o(t.shapes,d)}else o(t.shapes,l)}}if(this.isSkinnedMesh&&(s.bindMode=this.bindMode,s.bindMatrix=this.bindMatrix.toArray(),this.skeleton!==void 0&&(o(t.skeletons,this.skeleton),s.skeleton=this.skeleton.uuid)),this.material!==void 0)if(Array.isArray(this.material)){let c=[];for(let l=0,u=this.material.length;l<u;l++)c.push(o(t.materials,this.material[l]));s.material=c}else s.material=o(t.materials,this.material);if(this.children.length>0){s.children=[];for(let c=0;c<this.children.length;c++)s.children.push(this.children[c].toJSON(t).object)}if(this.animations.length>0){s.animations=[];for(let c=0;c<this.animations.length;c++){let l=this.animations[c];s.animations.push(o(t.animations,l))}}if(i){let c=a(t.geometries),l=a(t.materials),u=a(t.textures),f=a(t.images),d=a(t.shapes),h=a(t.skeletons),g=a(t.animations),x=a(t.nodes);c.length>0&&(r.geometries=c),l.length>0&&(r.materials=l),u.length>0&&(r.textures=u),f.length>0&&(r.images=f),d.length>0&&(r.shapes=d),h.length>0&&(r.skeletons=h),g.length>0&&(r.animations=g),x.length>0&&(r.nodes=x)}return r.object=s,r;function a(c){let l=[];for(let u in c){let f=c[u];delete f.metadata,l.push(f)}return l}}clone(t){return new this.constructor().copy(this,t)}copy(t,i=!0){if(this.name=t.name,this.up.copy(t.up),this.position.copy(t.position),this.rotation.order=t.rotation.order,this.quaternion.copy(t.quaternion),this.scale.copy(t.scale),this.pivot=t.pivot!==null?t.pivot.clone():null,this.matrix.copy(t.matrix),this.matrixWorld.copy(t.matrixWorld),this.matrixAutoUpdate=t.matrixAutoUpdate,this.matrixWorldAutoUpdate=t.matrixWorldAutoUpdate,this.matrixWorldNeedsUpdate=t.matrixWorldNeedsUpdate,this.layers.mask=t.layers.mask,this.visible=t.visible,this.castShadow=t.castShadow,this.receiveShadow=t.receiveShadow,this.frustumCulled=t.frustumCulled,this.renderOrder=t.renderOrder,this.static=t.static,this.animations=t.animations.slice(),this.userData=JSON.parse(JSON.stringify(t.userData)),i===!0)for(let r=0;r<t.children.length;r++){let s=t.children[r];this.add(s.clone())}return this}}return n.DEFAULT_UP=new k(0,1,0),n.DEFAULT_MATRIX_AUTO_UPDATE=!0,n.DEFAULT_MATRIX_WORLD_AUTO_UPDATE=!0,n})(),yr=class extends bi{constructor(){super(),this.isGroup=!0,this.type="Group"}},NN={type:"move"},oa=class{constructor(){this._targetRay=null,this._grip=null,this._hand=null}getHandSpace(){return this._hand===null&&(this._hand=new yr,this._hand.matrixAutoUpdate=!1,this._hand.visible=!1,this._hand.joints={},this._hand.inputState={pinching:!1}),this._hand}getTargetRaySpace(){return this._targetRay===null&&(this._targetRay=new yr,this._targetRay.matrixAutoUpdate=!1,this._targetRay.visible=!1,this._targetRay.hasLinearVelocity=!1,this._targetRay.linearVelocity=new k,this._targetRay.hasAngularVelocity=!1,this._targetRay.angularVelocity=new k),this._targetRay}getGripSpace(){return this._grip===null&&(this._grip=new yr,this._grip.matrixAutoUpdate=!1,this._grip.visible=!1,this._grip.hasLinearVelocity=!1,this._grip.linearVelocity=new k,this._grip.hasAngularVelocity=!1,this._grip.angularVelocity=new k,this._grip.eventsEnabled=!1),this._grip}dispatchEvent(e){return this._targetRay!==null&&this._targetRay.dispatchEvent(e),this._grip!==null&&this._grip.dispatchEvent(e),this._hand!==null&&this._hand.dispatchEvent(e),this}connect(e){if(e&&e.hand){let t=this._hand;if(t)for(let i of e.hand.values())this._getHandJoint(t,i)}return this.dispatchEvent({type:"connected",data:e}),this}disconnect(e){return this.dispatchEvent({type:"disconnected",data:e}),this._targetRay!==null&&(this._targetRay.visible=!1),this._grip!==null&&(this._grip.visible=!1),this._hand!==null&&(this._hand.visible=!1),this}update(e,t,i){let r=null,s=null,o=null,a=this._targetRay,c=this._grip,l=this._hand;if(e&&t.session.visibilityState!=="visible-blurred"){if(l&&e.hand){o=!0;for(let x of e.hand.values()){let m=t.getJointPose(x,i),p=this._getHandJoint(l,x);m!==null&&(p.matrix.fromArray(m.transform.matrix),p.matrix.decompose(p.position,p.rotation,p.scale),p.matrixWorldNeedsUpdate=!0,p.jointRadius=m.radius),p.visible=m!==null}let u=l.joints["index-finger-tip"],f=l.joints["thumb-tip"],d=u.position.distanceTo(f.position),h=.02,g=.005;l.inputState.pinching&&d>h+g?(l.inputState.pinching=!1,this.dispatchEvent({type:"pinchend",handedness:e.handedness,target:this})):!l.inputState.pinching&&d<=h-g&&(l.inputState.pinching=!0,this.dispatchEvent({type:"pinchstart",handedness:e.handedness,target:this}))}else c!==null&&e.gripSpace&&(s=t.getPose(e.gripSpace,i),s!==null&&(c.matrix.fromArray(s.transform.matrix),c.matrix.decompose(c.position,c.rotation,c.scale),c.matrixWorldNeedsUpdate=!0,s.linearVelocity?(c.hasLinearVelocity=!0,c.linearVelocity.copy(s.linearVelocity)):c.hasLinearVelocity=!1,s.angularVelocity?(c.hasAngularVelocity=!0,c.angularVelocity.copy(s.angularVelocity)):c.hasAngularVelocity=!1,c.eventsEnabled&&c.dispatchEvent({type:"gripUpdated",data:e,target:this})));a!==null&&(r=t.getPose(e.targetRaySpace,i),r===null&&s!==null&&(r=s),r!==null&&(a.matrix.fromArray(r.transform.matrix),a.matrix.decompose(a.position,a.rotation,a.scale),a.matrixWorldNeedsUpdate=!0,r.linearVelocity?(a.hasLinearVelocity=!0,a.linearVelocity.copy(r.linearVelocity)):a.hasLinearVelocity=!1,r.angularVelocity?(a.hasAngularVelocity=!0,a.angularVelocity.copy(r.angularVelocity)):a.hasAngularVelocity=!1,this.dispatchEvent(NN)))}return a!==null&&(a.visible=r!==null),c!==null&&(c.visible=s!==null),l!==null&&(l.visible=o!==null),this}_getHandJoint(e,t){if(e.joints[t.jointName]===void 0){let i=new yr;i.matrixAutoUpdate=!1,i.visible=!1,e.joints[t.jointName]=i,e.add(i)}return e.joints[t.jointName]}},KS={aliceblue:15792383,antiquewhite:16444375,aqua:65535,aquamarine:8388564,azure:15794175,beige:16119260,bisque:16770244,black:0,blanchedalmond:16772045,blue:255,blueviolet:9055202,brown:10824234,burlywood:14596231,cadetblue:6266528,chartreuse:8388352,chocolate:13789470,coral:16744272,cornflowerblue:6591981,cornsilk:16775388,crimson:14423100,cyan:65535,darkblue:139,darkcyan:35723,darkgoldenrod:12092939,darkgray:11119017,darkgreen:25600,darkgrey:11119017,darkkhaki:12433259,darkmagenta:9109643,darkolivegreen:5597999,darkorange:16747520,darkorchid:10040012,darkred:9109504,darksalmon:15308410,darkseagreen:9419919,darkslateblue:4734347,darkslategray:3100495,darkslategrey:3100495,darkturquoise:52945,darkviolet:9699539,deeppink:16716947,deepskyblue:49151,dimgray:6908265,dimgrey:6908265,dodgerblue:2003199,firebrick:11674146,floralwhite:16775920,forestgreen:2263842,fuchsia:16711935,gainsboro:14474460,ghostwhite:16316671,gold:16766720,goldenrod:14329120,gray:8421504,green:32768,greenyellow:11403055,grey:8421504,honeydew:15794160,hotpink:16738740,indianred:13458524,indigo:4915330,ivory:16777200,khaki:15787660,lavender:15132410,lavenderblush:16773365,lawngreen:8190976,lemonchiffon:16775885,lightblue:11393254,lightcoral:15761536,lightcyan:14745599,lightgoldenrodyellow:16448210,lightgray:13882323,lightgreen:9498256,lightgrey:13882323,lightpink:16758465,lightsalmon:16752762,lightseagreen:2142890,lightskyblue:8900346,lightslategray:7833753,lightslategrey:7833753,lightsteelblue:11584734,lightyellow:16777184,lime:65280,limegreen:3329330,linen:16445670,magenta:16711935,maroon:8388608,mediumaquamarine:6737322,mediumblue:205,mediumorchid:12211667,mediumpurple:9662683,mediumseagreen:3978097,mediumslateblue:8087790,mediumspringgreen:64154,mediumturquoise:4772300,mediumvioletred:13047173,midnightblue:1644912,mintcream:16121850,mistyrose:16770273,moccasin:16770229,navajowhite:16768685,navy:128,oldlace:16643558,olive:8421376,olivedrab:7048739,orange:16753920,orangered:16729344,orchid:14315734,palegoldenrod:15657130,palegreen:10025880,paleturquoise:11529966,palevioletred:14381203,papayawhip:16773077,peachpuff:16767673,peru:13468991,pink:16761035,plum:14524637,powderblue:11591910,purple:8388736,rebeccapurple:6697881,red:16711680,rosybrown:12357519,royalblue:4286945,saddlebrown:9127187,salmon:16416882,sandybrown:16032864,seagreen:3050327,seashell:16774638,sienna:10506797,silver:12632256,skyblue:8900331,slateblue:6970061,slategray:7372944,slategrey:7372944,snow:16775930,springgreen:65407,steelblue:4620980,tan:13808780,teal:32896,thistle:14204888,tomato:16737095,turquoise:4251856,violet:15631086,wheat:16113331,white:16777215,whitesmoke:16119285,yellow:16776960,yellowgreen:10145074},zr={h:0,s:0,l:0},xd={h:0,s:0,l:0};function pv(n,e,t){return t<0&&(t+=1),t>1&&(t-=1),t<1/6?n+(e-n)*6*t:t<1/2?e:t<2/3?n+(e-n)*6*(2/3-t):n}var ct=class{constructor(e,t,i){return this.isColor=!0,this.r=1,this.g=1,this.b=1,this.set(e,t,i)}set(e,t,i){if(t===void 0&&i===void 0){let r=e;r&&r.isColor?this.copy(r):typeof r=="number"?this.setHex(r):typeof r=="string"&&this.setStyle(r)}else this.setRGB(e,t,i);return this}setScalar(e){return this.r=e,this.g=e,this.b=e,this}setHex(e,t=$n){return e=Math.floor(e),this.r=(e>>16&255)/255,this.g=(e>>8&255)/255,this.b=(e&255)/255,at.colorSpaceToWorking(this,t),this}setRGB(e,t,i,r=at.workingColorSpace){return this.r=e,this.g=t,this.b=i,at.colorSpaceToWorking(this,r),this}setHSL(e,t,i,r=at.workingColorSpace){if(e=bN(e,1),t=ut(t,0,1),i=ut(i,0,1),t===0)this.r=this.g=this.b=i;else{let s=i<=.5?i*(1+t):i+t-i*t,o=2*i-s;this.r=pv(o,s,e+1/3),this.g=pv(o,s,e),this.b=pv(o,s,e-1/3)}return at.colorSpaceToWorking(this,r),this}setStyle(e,t=$n){function i(s){s!==void 0&&parseFloat(s)<1&&Oe("Color: Alpha component of "+e+" will be ignored.")}let r;if(r=/^(\w+)\(([^\)]*)\)/.exec(e)){let s,o=r[1],a=r[2];switch(o){case"rgb":case"rgba":if(s=/^\s*(\d+)\s*,\s*(\d+)\s*,\s*(\d+)\s*(?:,\s*(\d*\.?\d+)\s*)?$/.exec(a))return i(s[4]),this.setRGB(Math.min(255,parseInt(s[1],10))/255,Math.min(255,parseInt(s[2],10))/255,Math.min(255,parseInt(s[3],10))/255,t);if(s=/^\s*(\d+)\%\s*,\s*(\d+)\%\s*,\s*(\d+)\%\s*(?:,\s*(\d*\.?\d+)\s*)?$/.exec(a))return i(s[4]),this.setRGB(Math.min(100,parseInt(s[1],10))/100,Math.min(100,parseInt(s[2],10))/100,Math.min(100,parseInt(s[3],10))/100,t);break;case"hsl":case"hsla":if(s=/^\s*(\d*\.?\d+)\s*,\s*(\d*\.?\d+)\%\s*,\s*(\d*\.?\d+)\%\s*(?:,\s*(\d*\.?\d+)\s*)?$/.exec(a))return i(s[4]),this.setHSL(parseFloat(s[1])/360,parseFloat(s[2])/100,parseFloat(s[3])/100,t);break;default:Oe("Color: Unknown color model "+e)}}else if(r=/^\#([A-Fa-f\d]+)$/.exec(e)){let s=r[1],o=s.length;if(o===3)return this.setRGB(parseInt(s.charAt(0),16)/15,parseInt(s.charAt(1),16)/15,parseInt(s.charAt(2),16)/15,t);if(o===6)return this.setHex(parseInt(s,16),t);Oe("Color: Invalid hex color "+e)}else if(e&&e.length>0)return this.setColorName(e,t);return this}setColorName(e,t=$n){let i=KS[e.toLowerCase()];return i!==void 0?this.setHex(i,t):Oe("Color: Unknown color "+e),this}clone(){return new this.constructor(this.r,this.g,this.b)}copy(e){return this.r=e.r,this.g=e.g,this.b=e.b,this}copySRGBToLinear(e){return this.r=_r(e.r),this.g=_r(e.g),this.b=_r(e.b),this}copyLinearToSRGB(e){return this.r=ta(e.r),this.g=ta(e.g),this.b=ta(e.b),this}convertSRGBToLinear(){return this.copySRGBToLinear(this),this}convertLinearToSRGB(){return this.copyLinearToSRGB(this),this}getHex(e=$n){return at.workingToColorSpace(wn.copy(this),e),Math.round(ut(wn.r*255,0,255))*65536+Math.round(ut(wn.g*255,0,255))*256+Math.round(ut(wn.b*255,0,255))}getHexString(e=$n){return("000000"+this.getHex(e).toString(16)).slice(-6)}getHSL(e,t=at.workingColorSpace){at.workingToColorSpace(wn.copy(this),t);let i=wn.r,r=wn.g,s=wn.b,o=Math.max(i,r,s),a=Math.min(i,r,s),c,l,u=(a+o)/2;if(a===o)c=0,l=0;else{let f=o-a;switch(l=u<=.5?f/(o+a):f/(2-o-a),o){case i:c=(r-s)/f+(r<s?6:0);break;case r:c=(s-i)/f+2;break;case s:c=(i-r)/f+4;break}c/=6}return e.h=c,e.s=l,e.l=u,e}getRGB(e,t=at.workingColorSpace){return at.workingToColorSpace(wn.copy(this),t),e.r=wn.r,e.g=wn.g,e.b=wn.b,e}getStyle(e=$n){at.workingToColorSpace(wn.copy(this),e);let t=wn.r,i=wn.g,r=wn.b;return e!==$n?`color(${e} ${t.toFixed(3)} ${i.toFixed(3)} ${r.toFixed(3)})`:`rgb(${Math.round(t*255)},${Math.round(i*255)},${Math.round(r*255)})`}offsetHSL(e,t,i){return this.getHSL(zr),this.setHSL(zr.h+e,zr.s+t,zr.l+i)}add(e){return this.r+=e.r,this.g+=e.g,this.b+=e.b,this}addColors(e,t){return this.r=e.r+t.r,this.g=e.g+t.g,this.b=e.b+t.b,this}addScalar(e){return this.r+=e,this.g+=e,this.b+=e,this}sub(e){return this.r=Math.max(0,this.r-e.r),this.g=Math.max(0,this.g-e.g),this.b=Math.max(0,this.b-e.b),this}multiply(e){return this.r*=e.r,this.g*=e.g,this.b*=e.b,this}multiplyScalar(e){return this.r*=e,this.g*=e,this.b*=e,this}lerp(e,t){return this.r+=(e.r-this.r)*t,this.g+=(e.g-this.g)*t,this.b+=(e.b-this.b)*t,this}lerpColors(e,t,i){return this.r=e.r+(t.r-e.r)*i,this.g=e.g+(t.g-e.g)*i,this.b=e.b+(t.b-e.b)*i,this}lerpHSL(e,t){this.getHSL(zr),e.getHSL(xd);let i=cv(zr.h,xd.h,t),r=cv(zr.s,xd.s,t),s=cv(zr.l,xd.l,t);return this.setHSL(i,r,s),this}setFromVector3(e){return this.r=e.x,this.g=e.y,this.b=e.z,this}applyMatrix3(e){let t=this.r,i=this.g,r=this.b,s=e.elements;return this.r=s[0]*t+s[3]*i+s[6]*r,this.g=s[1]*t+s[4]*i+s[7]*r,this.b=s[2]*t+s[5]*i+s[8]*r,this}equals(e){return e.r===this.r&&e.g===this.g&&e.b===this.b}fromArray(e,t=0){return this.r=e[t],this.g=e[t+1],this.b=e[t+2],this}toArray(e=[],t=0){return e[t]=this.r,e[t+1]=this.g,e[t+2]=this.b,e}fromBufferAttribute(e,t){return this.r=e.getX(t),this.g=e.getY(t),this.b=e.getZ(t),this}toJSON(){return this.getHex()}*[Symbol.iterator](){yield this.r,yield this.g,yield this.b}},wn=new ct;ct.NAMES=KS;var Fc=class n{constructor(e,t=25e-5){this.isFogExp2=!0,this.name="",this.color=new ct(e),this.density=t}clone(){return new n(this.color,this.density)}toJSON(){return{type:"FogExp2",name:this.name,color:this.color.getHex(),density:this.density}}};var Lc=class extends bi{constructor(){super(),this.isScene=!0,this.type="Scene",this.background=null,this.environment=null,this.fog=null,this.backgroundBlurriness=0,this.backgroundIntensity=1,this.backgroundRotation=new sa,this.environmentIntensity=1,this.environmentRotation=new sa,this.overrideMaterial=null,typeof __THREE_DEVTOOLS__<"u"&&__THREE_DEVTOOLS__.dispatchEvent(new CustomEvent("observe",{detail:this}))}copy(e,t){return super.copy(e,t),e.background!==null&&(this.background=e.background.clone()),e.environment!==null&&(this.environment=e.environment.clone()),e.fog!==null&&(this.fog=e.fog.clone()),this.backgroundBlurriness=e.backgroundBlurriness,this.backgroundIntensity=e.backgroundIntensity,this.backgroundRotation.copy(e.backgroundRotation),this.environmentIntensity=e.environmentIntensity,this.environmentRotation.copy(e.environmentRotation),e.overrideMaterial!==null&&(this.overrideMaterial=e.overrideMaterial.clone()),this.matrixAutoUpdate=e.matrixAutoUpdate,this}toJSON(e){let t=super.toJSON(e);return this.fog!==null&&(t.object.fog=this.fog.toJSON()),this.backgroundBlurriness>0&&(t.object.backgroundBlurriness=this.backgroundBlurriness),this.backgroundIntensity!==1&&(t.object.backgroundIntensity=this.backgroundIntensity),t.object.backgroundRotation=this.backgroundRotation.toArray(),this.environmentIntensity!==1&&(t.object.environmentIntensity=this.environmentIntensity),t.object.environmentRotation=this.environmentRotation.toArray(),t}},_i=new k,pr=new k,mv=new k,mr=new k,qo=new k,Xo=new k,sS=new k,gv=new k,vv=new k,yv=new k,_v=new kt,xv=new kt,Mv=new kt,qr=class n{constructor(e=new k,t=new k,i=new k){this.a=e,this.b=t,this.c=i}static getNormal(e,t,i,r){r.subVectors(i,t),_i.subVectors(e,t),r.cross(_i);let s=r.lengthSq();return s>0?r.multiplyScalar(1/Math.sqrt(s)):r.set(0,0,0)}static getBarycoord(e,t,i,r,s){_i.subVectors(r,t),pr.subVectors(i,t),mv.subVectors(e,t);let o=_i.dot(_i),a=_i.dot(pr),c=_i.dot(mv),l=pr.dot(pr),u=pr.dot(mv),f=o*l-a*a;if(f===0)return s.set(0,0,0),null;let d=1/f,h=(l*c-a*u)*d,g=(o*u-a*c)*d;return s.set(1-h-g,g,h)}static containsPoint(e,t,i,r){return this.getBarycoord(e,t,i,r,mr)===null?!1:mr.x>=0&&mr.y>=0&&mr.x+mr.y<=1}static getInterpolation(e,t,i,r,s,o,a,c){return this.getBarycoord(e,t,i,r,mr)===null?(c.x=0,c.y=0,"z"in c&&(c.z=0),"w"in c&&(c.w=0),null):(c.setScalar(0),c.addScaledVector(s,mr.x),c.addScaledVector(o,mr.y),c.addScaledVector(a,mr.z),c)}static getInterpolatedAttribute(e,t,i,r,s,o){return _v.setScalar(0),xv.setScalar(0),Mv.setScalar(0),_v.fromBufferAttribute(e,t),xv.fromBufferAttribute(e,i),Mv.fromBufferAttribute(e,r),o.setScalar(0),o.addScaledVector(_v,s.x),o.addScaledVector(xv,s.y),o.addScaledVector(Mv,s.z),o}static isFrontFacing(e,t,i,r){return _i.subVectors(i,t),pr.subVectors(e,t),_i.cross(pr).dot(r)<0}set(e,t,i){return this.a.copy(e),this.b.copy(t),this.c.copy(i),this}setFromPointsAndIndices(e,t,i,r){return this.a.copy(e[t]),this.b.copy(e[i]),this.c.copy(e[r]),this}setFromAttributeAndIndices(e,t,i,r){return this.a.fromBufferAttribute(e,t),this.b.fromBufferAttribute(e,i),this.c.fromBufferAttribute(e,r),this}clone(){return new this.constructor().copy(this)}copy(e){return this.a.copy(e.a),this.b.copy(e.b),this.c.copy(e.c),this}getArea(){return _i.subVectors(this.c,this.b),pr.subVectors(this.a,this.b),_i.cross(pr).length()*.5}getMidpoint(e){return e.addVectors(this.a,this.b).add(this.c).multiplyScalar(1/3)}getNormal(e){return n.getNormal(this.a,this.b,this.c,e)}getPlane(e){return e.setFromCoplanarPoints(this.a,this.b,this.c)}getBarycoord(e,t){return n.getBarycoord(e,this.a,this.b,this.c,t)}getInterpolation(e,t,i,r,s){return n.getInterpolation(e,this.a,this.b,this.c,t,i,r,s)}containsPoint(e){return n.containsPoint(e,this.a,this.b,this.c)}isFrontFacing(e){return n.isFrontFacing(this.a,this.b,this.c,e)}intersectsBox(e){return e.intersectsTriangle(this)}closestPointToPoint(e,t){let i=this.a,r=this.b,s=this.c,o,a;qo.subVectors(r,i),Xo.subVectors(s,i),gv.subVectors(e,i);let c=qo.dot(gv),l=Xo.dot(gv);if(c<=0&&l<=0)return t.copy(i);vv.subVectors(e,r);let u=qo.dot(vv),f=Xo.dot(vv);if(u>=0&&f<=u)return t.copy(r);let d=c*f-u*l;if(d<=0&&c>=0&&u<=0)return o=c/(c-u),t.copy(i).addScaledVector(qo,o);yv.subVectors(e,s);let h=qo.dot(yv),g=Xo.dot(yv);if(g>=0&&h<=g)return t.copy(s);let x=h*l-c*g;if(x<=0&&l>=0&&g<=0)return a=l/(l-g),t.copy(i).addScaledVector(Xo,a);let m=u*g-h*f;if(m<=0&&f-u>=0&&h-g>=0)return sS.subVectors(s,r),a=(f-u)/(f-u+(h-g)),t.copy(r).addScaledVector(sS,a);let p=1/(m+x+d);return o=x*p,a=d*p,t.copy(i).addScaledVector(qo,o).addScaledVector(Xo,a)}equals(e){return e.a.equals(this.a)&&e.b.equals(this.b)&&e.c.equals(this.c)}},Yr=class{constructor(e=new k(1/0,1/0,1/0),t=new k(-1/0,-1/0,-1/0)){this.isBox3=!0,this.min=e,this.max=t}set(e,t){return this.min.copy(e),this.max.copy(t),this}setFromArray(e){this.makeEmpty();for(let t=0,i=e.length;t<i;t+=3)this.expandByPoint(xi.fromArray(e,t));return this}setFromBufferAttribute(e){this.makeEmpty();for(let t=0,i=e.count;t<i;t++)this.expandByPoint(xi.fromBufferAttribute(e,t));return this}setFromPoints(e){this.makeEmpty();for(let t=0,i=e.length;t<i;t++)this.expandByPoint(e[t]);return this}setFromCenterAndSize(e,t){let i=xi.copy(t).multiplyScalar(.5);return this.min.copy(e).sub(i),this.max.copy(e).add(i),this}setFromObject(e,t=!1){return this.makeEmpty(),this.expandByObject(e,t)}clone(){return new this.constructor().copy(this)}copy(e){return this.min.copy(e.min),this.max.copy(e.max),this}makeEmpty(){return this.min.x=this.min.y=this.min.z=1/0,this.max.x=this.max.y=this.max.z=-1/0,this}isEmpty(){return this.max.x<this.min.x||this.max.y<this.min.y||this.max.z<this.min.z}getCenter(e){return this.isEmpty()?e.set(0,0,0):e.addVectors(this.min,this.max).multiplyScalar(.5)}getSize(e){return this.isEmpty()?e.set(0,0,0):e.subVectors(this.max,this.min)}expandByPoint(e){return this.min.min(e),this.max.max(e),this}expandByVector(e){return this.min.sub(e),this.max.add(e),this}expandByScalar(e){return this.min.addScalar(-e),this.max.addScalar(e),this}expandByObject(e,t=!1){e.updateWorldMatrix(!1,!1);let i=e.geometry;if(i!==void 0){let s=i.getAttribute("position");if(t===!0&&s!==void 0&&e.isInstancedMesh!==!0)for(let o=0,a=s.count;o<a;o++)e.isMesh===!0?e.getVertexPosition(o,xi):xi.fromBufferAttribute(s,o),xi.applyMatrix4(e.matrixWorld),this.expandByPoint(xi);else e.boundingBox!==void 0?(e.boundingBox===null&&e.computeBoundingBox(),Md.copy(e.boundingBox)):(i.boundingBox===null&&i.computeBoundingBox(),Md.copy(i.boundingBox)),Md.applyMatrix4(e.matrixWorld),this.union(Md)}let r=e.children;for(let s=0,o=r.length;s<o;s++)this.expandByObject(r[s],t);return this}containsPoint(e){return e.x>=this.min.x&&e.x<=this.max.x&&e.y>=this.min.y&&e.y<=this.max.y&&e.z>=this.min.z&&e.z<=this.max.z}containsBox(e){return this.min.x<=e.min.x&&e.max.x<=this.max.x&&this.min.y<=e.min.y&&e.max.y<=this.max.y&&this.min.z<=e.min.z&&e.max.z<=this.max.z}getParameter(e,t){return t.set((e.x-this.min.x)/(this.max.x-this.min.x),(e.y-this.min.y)/(this.max.y-this.min.y),(e.z-this.min.z)/(this.max.z-this.min.z))}intersectsBox(e){return e.max.x>=this.min.x&&e.min.x<=this.max.x&&e.max.y>=this.min.y&&e.min.y<=this.max.y&&e.max.z>=this.min.z&&e.min.z<=this.max.z}intersectsSphere(e){return this.clampPoint(e.center,xi),xi.distanceToSquared(e.center)<=e.radius*e.radius}intersectsPlane(e){let t,i;return e.normal.x>0?(t=e.normal.x*this.min.x,i=e.normal.x*this.max.x):(t=e.normal.x*this.max.x,i=e.normal.x*this.min.x),e.normal.y>0?(t+=e.normal.y*this.min.y,i+=e.normal.y*this.max.y):(t+=e.normal.y*this.max.y,i+=e.normal.y*this.min.y),e.normal.z>0?(t+=e.normal.z*this.min.z,i+=e.normal.z*this.max.z):(t+=e.normal.z*this.max.z,i+=e.normal.z*this.min.z),t<=-e.constant&&i>=-e.constant}intersectsTriangle(e){if(this.isEmpty())return!1;this.getCenter(Cc),bd.subVectors(this.max,Cc),Yo.subVectors(e.a,Cc),Zo.subVectors(e.b,Cc),Jo.subVectors(e.c,Cc),Gr.subVectors(Zo,Yo),jr.subVectors(Jo,Zo),Ns.subVectors(Yo,Jo);let t=[0,-Gr.z,Gr.y,0,-jr.z,jr.y,0,-Ns.z,Ns.y,Gr.z,0,-Gr.x,jr.z,0,-jr.x,Ns.z,0,-Ns.x,-Gr.y,Gr.x,0,-jr.y,jr.x,0,-Ns.y,Ns.x,0];return!bv(t,Yo,Zo,Jo,bd)||(t=[1,0,0,0,1,0,0,0,1],!bv(t,Yo,Zo,Jo,bd))?!1:(Sd.crossVectors(Gr,jr),t=[Sd.x,Sd.y,Sd.z],bv(t,Yo,Zo,Jo,bd))}clampPoint(e,t){return t.copy(e).clamp(this.min,this.max)}distanceToPoint(e){return this.clampPoint(e,xi).distanceTo(e)}getBoundingSphere(e){return this.isEmpty()?e.makeEmpty():(this.getCenter(e.center),e.radius=this.getSize(xi).length()*.5),e}intersect(e){return this.min.max(e.min),this.max.min(e.max),this.isEmpty()&&this.makeEmpty(),this}union(e){return this.min.min(e.min),this.max.max(e.max),this}applyMatrix4(e){return this.isEmpty()?this:(gr[0].set(this.min.x,this.min.y,this.min.z).applyMatrix4(e),gr[1].set(this.min.x,this.min.y,this.max.z).applyMatrix4(e),gr[2].set(this.min.x,this.max.y,this.min.z).applyMatrix4(e),gr[3].set(this.min.x,this.max.y,this.max.z).applyMatrix4(e),gr[4].set(this.max.x,this.min.y,this.min.z).applyMatrix4(e),gr[5].set(this.max.x,this.min.y,this.max.z).applyMatrix4(e),gr[6].set(this.max.x,this.max.y,this.min.z).applyMatrix4(e),gr[7].set(this.max.x,this.max.y,this.max.z).applyMatrix4(e),this.setFromPoints(gr),this)}translate(e){return this.min.add(e),this.max.add(e),this}equals(e){return e.min.equals(this.min)&&e.max.equals(this.max)}toJSON(){return{min:this.min.toArray(),max:this.max.toArray()}}fromJSON(e){return this.min.fromArray(e.min),this.max.fromArray(e.max),this}},gr=[new k,new k,new k,new k,new k,new k,new k,new k],xi=new k,Md=new Yr,Yo=new k,Zo=new k,Jo=new k,Gr=new k,jr=new k,Ns=new k,Cc=new k,bd=new k,Sd=new k,Ps=new k;function bv(n,e,t,i,r){for(let s=0,o=n.length-3;s<=o;s+=3){Ps.fromArray(n,s);let a=r.x*Math.abs(Ps.x)+r.y*Math.abs(Ps.y)+r.z*Math.abs(Ps.z),c=e.dot(Ps),l=t.dot(Ps),u=i.dot(Ps);if(Math.max(-Math.max(c,l,u),Math.min(c,l,u))>a)return!1}return!0}var Zt=new k,Ed=new gt,PN=0,Cn=class extends Hi{constructor(e,t,i=!1){if(super(),Array.isArray(e))throw new TypeError("THREE.BufferAttribute: array should be a Typed Array.");this.isBufferAttribute=!0,Object.defineProperty(this,"id",{value:PN++}),this.name="",this.array=e,this.itemSize=t,this.count=e!==void 0?e.length/t:0,this.normalized=i,this.usage=kv,this.updateRanges=[],this.gpuType=wi,this.version=0}onUploadCallback(){}set needsUpdate(e){e===!0&&this.version++}setUsage(e){return this.usage=e,this}addUpdateRange(e,t){this.updateRanges.push({start:e,count:t})}clearUpdateRanges(){this.updateRanges.length=0}copy(e){return this.name=e.name,this.array=new e.array.constructor(e.array),this.itemSize=e.itemSize,this.count=e.count,this.normalized=e.normalized,this.usage=e.usage,this.gpuType=e.gpuType,this}copyAt(e,t,i){e*=this.itemSize,i*=t.itemSize;for(let r=0,s=this.itemSize;r<s;r++)this.array[e+r]=t.array[i+r];return this}copyArray(e){return this.array.set(e),this}applyMatrix3(e){if(this.itemSize===2)for(let t=0,i=this.count;t<i;t++)Ed.fromBufferAttribute(this,t),Ed.applyMatrix3(e),this.setXY(t,Ed.x,Ed.y);else if(this.itemSize===3)for(let t=0,i=this.count;t<i;t++)Zt.fromBufferAttribute(this,t),Zt.applyMatrix3(e),this.setXYZ(t,Zt.x,Zt.y,Zt.z);return this}applyMatrix4(e){for(let t=0,i=this.count;t<i;t++)Zt.fromBufferAttribute(this,t),Zt.applyMatrix4(e),this.setXYZ(t,Zt.x,Zt.y,Zt.z);return this}applyNormalMatrix(e){for(let t=0,i=this.count;t<i;t++)Zt.fromBufferAttribute(this,t),Zt.applyNormalMatrix(e),this.setXYZ(t,Zt.x,Zt.y,Zt.z);return this}transformDirection(e){for(let t=0,i=this.count;t<i;t++)Zt.fromBufferAttribute(this,t),Zt.transformDirection(e),this.setXYZ(t,Zt.x,Zt.y,Zt.z);return this}set(e,t=0){return this.array.set(e,t),this}getComponent(e,t){let i=this.array[e*this.itemSize+t];return this.normalized&&(i=Ec(i,this.array)),i}setComponent(e,t,i){return this.normalized&&(i=Ln(i,this.array)),this.array[e*this.itemSize+t]=i,this}getX(e){let t=this.array[e*this.itemSize];return this.normalized&&(t=Ec(t,this.array)),t}setX(e,t){return this.normalized&&(t=Ln(t,this.array)),this.array[e*this.itemSize]=t,this}getY(e){let t=this.array[e*this.itemSize+1];return this.normalized&&(t=Ec(t,this.array)),t}setY(e,t){return this.normalized&&(t=Ln(t,this.array)),this.array[e*this.itemSize+1]=t,this}getZ(e){let t=this.array[e*this.itemSize+2];return this.normalized&&(t=Ec(t,this.array)),t}setZ(e,t){return this.normalized&&(t=Ln(t,this.array)),this.array[e*this.itemSize+2]=t,this}getW(e){let t=this.array[e*this.itemSize+3];return this.normalized&&(t=Ec(t,this.array)),t}setW(e,t){return this.normalized&&(t=Ln(t,this.array)),this.array[e*this.itemSize+3]=t,this}setXY(e,t,i){return e*=this.itemSize,this.normalized&&(t=Ln(t,this.array),i=Ln(i,this.array)),this.array[e+0]=t,this.array[e+1]=i,this}setXYZ(e,t,i,r){return e*=this.itemSize,this.normalized&&(t=Ln(t,this.array),i=Ln(i,this.array),r=Ln(r,this.array)),this.array[e+0]=t,this.array[e+1]=i,this.array[e+2]=r,this}setXYZW(e,t,i,r,s){return e*=this.itemSize,this.normalized&&(t=Ln(t,this.array),i=Ln(i,this.array),r=Ln(r,this.array),s=Ln(s,this.array)),this.array[e+0]=t,this.array[e+1]=i,this.array[e+2]=r,this.array[e+3]=s,this}onUpload(e){return this.onUploadCallback=e,this}clone(){return new this.constructor(this.array,this.itemSize).copy(this)}toJSON(){let e={itemSize:this.itemSize,type:this.array.constructor.name,array:Array.from(this.array),normalized:this.normalized};return this.name!==""&&(e.name=this.name),this.usage!==kv&&(e.usage=this.usage),e}dispose(){this.dispatchEvent({type:"dispose"})}};var kc=class extends Cn{constructor(e,t,i){super(new Uint16Array(e),t,i)}};var Uc=class extends Cn{constructor(e,t,i){super(new Uint32Array(e),t,i)}};var cn=class extends Cn{constructor(e,t,i){super(new Float32Array(e),t,i)}},ON=new Yr,Tc=new k,Sv=new k,Bs=class{constructor(e=new k,t=-1){this.isSphere=!0,this.center=e,this.radius=t}set(e,t){return this.center.copy(e),this.radius=t,this}setFromPoints(e,t){let i=this.center;t!==void 0?i.copy(t):ON.setFromPoints(e).getCenter(i);let r=0;for(let s=0,o=e.length;s<o;s++)r=Math.max(r,i.distanceToSquared(e[s]));return this.radius=Math.sqrt(r),this}copy(e){return this.center.copy(e.center),this.radius=e.radius,this}isEmpty(){return this.radius<0}makeEmpty(){return this.center.set(0,0,0),this.radius=-1,this}containsPoint(e){return e.distanceToSquared(this.center)<=this.radius*this.radius}distanceToPoint(e){return e.distanceTo(this.center)-this.radius}intersectsSphere(e){let t=this.radius+e.radius;return e.center.distanceToSquared(this.center)<=t*t}intersectsBox(e){return e.intersectsSphere(this)}intersectsPlane(e){return Math.abs(e.distanceToPoint(this.center))<=this.radius}clampPoint(e,t){let i=this.center.distanceToSquared(e);return t.copy(e),i>this.radius*this.radius&&(t.sub(this.center).normalize(),t.multiplyScalar(this.radius).add(this.center)),t}getBoundingBox(e){return this.isEmpty()?(e.makeEmpty(),e):(e.set(this.center,this.center),e.expandByScalar(this.radius),e)}applyMatrix4(e){return this.center.applyMatrix4(e),this.radius=this.radius*e.getMaxScaleOnAxis(),this}translate(e){return this.center.add(e),this}expandByPoint(e){if(this.isEmpty())return this.center.copy(e),this.radius=0,this;Tc.subVectors(e,this.center);let t=Tc.lengthSq();if(t>this.radius*this.radius){let i=Math.sqrt(t),r=(i-this.radius)*.5;this.center.addScaledVector(Tc,r/i),this.radius+=r}return this}union(e){return e.isEmpty()?this:this.isEmpty()?(this.copy(e),this):(this.center.equals(e.center)===!0?this.radius=Math.max(this.radius,e.radius):(Sv.subVectors(e.center,this.center).setLength(e.radius),this.expandByPoint(Tc.copy(e.center).add(Sv)),this.expandByPoint(Tc.copy(e.center).sub(Sv))),this)}equals(e){return e.center.equals(this.center)&&e.radius===this.radius}clone(){return new this.constructor().copy(this)}toJSON(){return{radius:this.radius,center:this.center.toArray()}}fromJSON(e){return this.radius=e.radius,this.center.fromArray(e.center),this}},FN=0,ri=new Lt,Ev=new bi,Ko=new k,Wn=new Yr,Dc=new Yr,an=new k,Tn=class n extends Hi{constructor(){super(),this.isBufferGeometry=!0,Object.defineProperty(this,"id",{value:FN++}),this.uuid=il(),this.name="",this.type="BufferGeometry",this.index=null,this.indirect=null,this.indirectOffset=0,this.attributes={},this.morphAttributes={},this.morphTargetsRelative=!1,this.groups=[],this.boundingBox=null,this.boundingSphere=null,this.drawRange={start:0,count:1/0},this.userData={}}getIndex(){return this.index}setIndex(e){return Array.isArray(e)?this.index=new(xN(e)?Uc:kc)(e,1):this.index=e,this}setIndirect(e,t=0){return this.indirect=e,this.indirectOffset=t,this}getIndirect(){return this.indirect}getAttribute(e){return this.attributes[e]}setAttribute(e,t){return this.attributes[e]=t,this}deleteAttribute(e){return delete this.attributes[e],this}hasAttribute(e){return this.attributes[e]!==void 0}addGroup(e,t,i=0){this.groups.push({start:e,count:t,materialIndex:i})}clearGroups(){this.groups=[]}setDrawRange(e,t){this.drawRange.start=e,this.drawRange.count=t}applyMatrix4(e){let t=this.attributes.position;t!==void 0&&(t.applyMatrix4(e),t.needsUpdate=!0);let i=this.attributes.normal;if(i!==void 0){let s=new Be().getNormalMatrix(e);i.applyNormalMatrix(s),i.needsUpdate=!0}let r=this.attributes.tangent;return r!==void 0&&(r.transformDirection(e),r.needsUpdate=!0),this.boundingBox!==null&&this.computeBoundingBox(),this.boundingSphere!==null&&this.computeBoundingSphere(),this}applyQuaternion(e){return ri.makeRotationFromQuaternion(e),this.applyMatrix4(ri),this}rotateX(e){return ri.makeRotationX(e),this.applyMatrix4(ri),this}rotateY(e){return ri.makeRotationY(e),this.applyMatrix4(ri),this}rotateZ(e){return ri.makeRotationZ(e),this.applyMatrix4(ri),this}translate(e,t,i){return ri.makeTranslation(e,t,i),this.applyMatrix4(ri),this}scale(e,t,i){return ri.makeScale(e,t,i),this.applyMatrix4(ri),this}lookAt(e){return Ev.lookAt(e),Ev.updateMatrix(),this.applyMatrix4(Ev.matrix),this}center(){return this.computeBoundingBox(),this.boundingBox.getCenter(Ko).negate(),this.translate(Ko.x,Ko.y,Ko.z),this}setFromPoints(e){let t=this.getAttribute("position");if(t===void 0){let i=[];for(let r=0,s=e.length;r<s;r++){let o=e[r];i.push(o.x,o.y,o.z||0)}this.setAttribute("position",new cn(i,3))}else{let i=Math.min(e.length,t.count);for(let r=0;r<i;r++){let s=e[r];t.setXYZ(r,s.x,s.y,s.z||0)}e.length>t.count&&Oe("BufferGeometry: Buffer size too small for points data. Use .dispose() and create a new geometry."),t.needsUpdate=!0}return this}computeBoundingBox(){this.boundingBox===null&&(this.boundingBox=new Yr);let e=this.attributes.position,t=this.morphAttributes.position;if(e&&e.isGLBufferAttribute){Le("BufferGeometry.computeBoundingBox(): GLBufferAttribute requires a manual bounding box.",this),this.boundingBox.set(new k(-1/0,-1/0,-1/0),new k(1/0,1/0,1/0));return}if(e!==void 0){if(this.boundingBox.setFromBufferAttribute(e),t)for(let i=0,r=t.length;i<r;i++){let s=t[i];Wn.setFromBufferAttribute(s),this.morphTargetsRelative?(an.addVectors(this.boundingBox.min,Wn.min),this.boundingBox.expandByPoint(an),an.addVectors(this.boundingBox.max,Wn.max),this.boundingBox.expandByPoint(an)):(this.boundingBox.expandByPoint(Wn.min),this.boundingBox.expandByPoint(Wn.max))}}else this.boundingBox.makeEmpty();(isNaN(this.boundingBox.min.x)||isNaN(this.boundingBox.min.y)||isNaN(this.boundingBox.min.z))&&Le('BufferGeometry.computeBoundingBox(): Computed min/max have NaN values. The "position" attribute is likely to have NaN values.',this)}computeBoundingSphere(){this.boundingSphere===null&&(this.boundingSphere=new Bs);let e=this.attributes.position,t=this.morphAttributes.position;if(e&&e.isGLBufferAttribute){Le("BufferGeometry.computeBoundingSphere(): GLBufferAttribute requires a manual bounding sphere.",this),this.boundingSphere.set(new k,1/0);return}if(e){let i=this.boundingSphere.center;if(Wn.setFromBufferAttribute(e),t)for(let s=0,o=t.length;s<o;s++){let a=t[s];Dc.setFromBufferAttribute(a),this.morphTargetsRelative?(an.addVectors(Wn.min,Dc.min),Wn.expandByPoint(an),an.addVectors(Wn.max,Dc.max),Wn.expandByPoint(an)):(Wn.expandByPoint(Dc.min),Wn.expandByPoint(Dc.max))}Wn.getCenter(i);let r=0;for(let s=0,o=e.count;s<o;s++)an.fromBufferAttribute(e,s),r=Math.max(r,i.distanceToSquared(an));if(t)for(let s=0,o=t.length;s<o;s++){let a=t[s],c=this.morphTargetsRelative;for(let l=0,u=a.count;l<u;l++)an.fromBufferAttribute(a,l),c&&(Ko.fromBufferAttribute(e,l),an.add(Ko)),r=Math.max(r,i.distanceToSquared(an))}this.boundingSphere.radius=Math.sqrt(r),isNaN(this.boundingSphere.radius)&&Le('BufferGeometry.computeBoundingSphere(): Computed radius is NaN. The "position" attribute is likely to have NaN values.',this)}}computeTangents(){let e=this.index,t=this.attributes;if(e===null||t.position===void 0||t.normal===void 0||t.uv===void 0){Le("BufferGeometry: .computeTangents() failed. Missing required attributes (index, position, normal or uv)");return}let i=t.position,r=t.normal,s=t.uv;this.hasAttribute("tangent")===!1&&this.setAttribute("tangent",new Cn(new Float32Array(4*i.count),4));let o=this.getAttribute("tangent"),a=[],c=[];for(let y=0;y<i.count;y++)a[y]=new k,c[y]=new k;let l=new k,u=new k,f=new k,d=new gt,h=new gt,g=new gt,x=new k,m=new k;function p(y,C,P){l.fromBufferAttribute(i,y),u.fromBufferAttribute(i,C),f.fromBufferAttribute(i,P),d.fromBufferAttribute(s,y),h.fromBufferAttribute(s,C),g.fromBufferAttribute(s,P),u.sub(l),f.sub(l),h.sub(d),g.sub(d);let T=1/(h.x*g.y-g.x*h.y);isFinite(T)&&(x.copy(u).multiplyScalar(g.y).addScaledVector(f,-h.y).multiplyScalar(T),m.copy(f).multiplyScalar(h.x).addScaledVector(u,-g.x).multiplyScalar(T),a[y].add(x),a[C].add(x),a[P].add(x),c[y].add(m),c[C].add(m),c[P].add(m))}let b=this.groups;b.length===0&&(b=[{start:0,count:e.count}]);for(let y=0,C=b.length;y<C;++y){let P=b[y],T=P.start,F=P.count;for(let G=T,W=T+F;G<W;G+=3)p(e.getX(G+0),e.getX(G+1),e.getX(G+2))}let w=new k,S=new k,D=new k,E=new k;function A(y){D.fromBufferAttribute(r,y),E.copy(D);let C=a[y];w.copy(C),w.sub(D.multiplyScalar(D.dot(C))).normalize(),S.crossVectors(E,C);let T=S.dot(c[y])<0?-1:1;o.setXYZW(y,w.x,w.y,w.z,T)}for(let y=0,C=b.length;y<C;++y){let P=b[y],T=P.start,F=P.count;for(let G=T,W=T+F;G<W;G+=3)A(e.getX(G+0)),A(e.getX(G+1)),A(e.getX(G+2))}}computeVertexNormals(){let e=this.index,t=this.getAttribute("position");if(t!==void 0){let i=this.getAttribute("normal");if(i===void 0)i=new Cn(new Float32Array(t.count*3),3),this.setAttribute("normal",i);else for(let d=0,h=i.count;d<h;d++)i.setXYZ(d,0,0,0);let r=new k,s=new k,o=new k,a=new k,c=new k,l=new k,u=new k,f=new k;if(e)for(let d=0,h=e.count;d<h;d+=3){let g=e.getX(d+0),x=e.getX(d+1),m=e.getX(d+2);r.fromBufferAttribute(t,g),s.fromBufferAttribute(t,x),o.fromBufferAttribute(t,m),u.subVectors(o,s),f.subVectors(r,s),u.cross(f),a.fromBufferAttribute(i,g),c.fromBufferAttribute(i,x),l.fromBufferAttribute(i,m),a.add(u),c.add(u),l.add(u),i.setXYZ(g,a.x,a.y,a.z),i.setXYZ(x,c.x,c.y,c.z),i.setXYZ(m,l.x,l.y,l.z)}else for(let d=0,h=t.count;d<h;d+=3)r.fromBufferAttribute(t,d+0),s.fromBufferAttribute(t,d+1),o.fromBufferAttribute(t,d+2),u.subVectors(o,s),f.subVectors(r,s),u.cross(f),i.setXYZ(d+0,u.x,u.y,u.z),i.setXYZ(d+1,u.x,u.y,u.z),i.setXYZ(d+2,u.x,u.y,u.z);this.normalizeNormals(),i.needsUpdate=!0}}normalizeNormals(){let e=this.attributes.normal;for(let t=0,i=e.count;t<i;t++)an.fromBufferAttribute(e,t),an.normalize(),e.setXYZ(t,an.x,an.y,an.z)}toNonIndexed(){function e(a,c){let l=a.array,u=a.itemSize,f=a.normalized,d=new l.constructor(c.length*u),h=0,g=0;for(let x=0,m=c.length;x<m;x++){a.isInterleavedBufferAttribute?h=c[x]*a.data.stride+a.offset:h=c[x]*u;for(let p=0;p<u;p++)d[g++]=l[h++]}return new Cn(d,u,f)}if(this.index===null)return Oe("BufferGeometry.toNonIndexed(): BufferGeometry is already non-indexed."),this;let t=new n,i=this.index.array,r=this.attributes;for(let a in r){let c=r[a],l=e(c,i);t.setAttribute(a,l)}let s=this.morphAttributes;for(let a in s){let c=[],l=s[a];for(let u=0,f=l.length;u<f;u++){let d=l[u],h=e(d,i);c.push(h)}t.morphAttributes[a]=c}t.morphTargetsRelative=this.morphTargetsRelative;let o=this.groups;for(let a=0,c=o.length;a<c;a++){let l=o[a];t.addGroup(l.start,l.count,l.materialIndex)}return t}toJSON(){let e={metadata:{version:4.7,type:"BufferGeometry",generator:"BufferGeometry.toJSON"}};if(e.uuid=this.uuid,e.type=this.type,this.name!==""&&(e.name=this.name),Object.keys(this.userData).length>0&&(e.userData=this.userData),this.parameters!==void 0){let c=this.parameters;for(let l in c)c[l]!==void 0&&(e[l]=c[l]);return e}e.data={attributes:{}};let t=this.index;t!==null&&(e.data.index={type:t.array.constructor.name,array:Array.prototype.slice.call(t.array)});let i=this.attributes;for(let c in i){let l=i[c];e.data.attributes[c]=l.toJSON(e.data)}let r={},s=!1;for(let c in this.morphAttributes){let l=this.morphAttributes[c],u=[];for(let f=0,d=l.length;f<d;f++){let h=l[f];u.push(h.toJSON(e.data))}u.length>0&&(r[c]=u,s=!0)}s&&(e.data.morphAttributes=r,e.data.morphTargetsRelative=this.morphTargetsRelative);let o=this.groups;o.length>0&&(e.data.groups=JSON.parse(JSON.stringify(o)));let a=this.boundingSphere;return a!==null&&(e.data.boundingSphere=a.toJSON()),e}clone(){return new this.constructor().copy(this)}copy(e){this.index=null,this.attributes={},this.morphAttributes={},this.groups=[],this.boundingBox=null,this.boundingSphere=null;let t={};this.name=e.name;let i=e.index;i!==null&&this.setIndex(i.clone());let r=e.attributes;for(let l in r){let u=r[l];this.setAttribute(l,u.clone(t))}let s=e.morphAttributes;for(let l in s){let u=[],f=s[l];for(let d=0,h=f.length;d<h;d++)u.push(f[d].clone(t));this.morphAttributes[l]=u}this.morphTargetsRelative=e.morphTargetsRelative;let o=e.groups;for(let l=0,u=o.length;l<u;l++){let f=o[l];this.addGroup(f.start,f.count,f.materialIndex)}let a=e.boundingBox;a!==null&&(this.boundingBox=a.clone());let c=e.boundingSphere;return c!==null&&(this.boundingSphere=c.clone()),this.drawRange.start=e.drawRange.start,this.drawRange.count=e.drawRange.count,this.userData=e.userData,this}dispose(){this.dispatchEvent({type:"dispose"})}};var LN=0,Mr=class extends Hi{constructor(){super(),this.isMaterial=!0,Object.defineProperty(this,"id",{value:LN++}),this.uuid=il(),this.name="",this.type="Material",this.blending=ks,this.side=xr,this.vertexColors=!1,this.opacity=1,this.transparent=!1,this.alphaHash=!1,this.blendSrc=Hd,this.blendDst=zd,this.blendEquation=Xr,this.blendSrcAlpha=null,this.blendDstAlpha=null,this.blendEquationAlpha=null,this.blendColor=new ct(0,0,0),this.blendAlpha=0,this.depthFunc=Us,this.depthTest=!0,this.depthWrite=!0,this.stencilWriteMask=255,this.stencilFunc=Lv,this.stencilRef=0,this.stencilFuncMask=255,this.stencilFail=Ls,this.stencilZFail=Ls,this.stencilZPass=Ls,this.stencilWrite=!1,this.clippingPlanes=null,this.clipIntersection=!1,this.clipShadows=!1,this.shadowSide=null,this.colorWrite=!0,this.precision=null,this.polygonOffset=!1,this.polygonOffsetFactor=0,this.polygonOffsetUnits=0,this.dithering=!1,this.alphaToCoverage=!1,this.premultipliedAlpha=!1,this.forceSinglePass=!1,this.allowOverride=!0,this.visible=!0,this.toneMapped=!0,this.userData={},this.version=0,this._alphaTest=0}get alphaTest(){return this._alphaTest}set alphaTest(e){this._alphaTest>0!=e>0&&this.version++,this._alphaTest=e}onBeforeRender(){}onBeforeCompile(){}customProgramCacheKey(){return this.onBeforeCompile.toString()}setValues(e){if(e!==void 0)for(let t in e){let i=e[t];if(i===void 0){Oe(`Material: parameter '${t}' has value of undefined.`);continue}let r=this[t];if(r===void 0){Oe(`Material: '${t}' is not a property of THREE.${this.type}.`);continue}r&&r.isColor?r.set(i):r&&r.isVector3&&i&&i.isVector3?r.copy(i):this[t]=i}}toJSON(e){let t=e===void 0||typeof e=="string";t&&(e={textures:{},images:{}});let i={metadata:{version:4.7,type:"Material",generator:"Material.toJSON"}};i.uuid=this.uuid,i.type=this.type,this.name!==""&&(i.name=this.name),this.color&&this.color.isColor&&(i.color=this.color.getHex()),this.roughness!==void 0&&(i.roughness=this.roughness),this.metalness!==void 0&&(i.metalness=this.metalness),this.sheen!==void 0&&(i.sheen=this.sheen),this.sheenColor&&this.sheenColor.isColor&&(i.sheenColor=this.sheenColor.getHex()),this.sheenRoughness!==void 0&&(i.sheenRoughness=this.sheenRoughness),this.emissive&&this.emissive.isColor&&(i.emissive=this.emissive.getHex()),this.emissiveIntensity!==void 0&&this.emissiveIntensity!==1&&(i.emissiveIntensity=this.emissiveIntensity),this.specular&&this.specular.isColor&&(i.specular=this.specular.getHex()),this.specularIntensity!==void 0&&(i.specularIntensity=this.specularIntensity),this.specularColor&&this.specularColor.isColor&&(i.specularColor=this.specularColor.getHex()),this.shininess!==void 0&&(i.shininess=this.shininess),this.clearcoat!==void 0&&(i.clearcoat=this.clearcoat),this.clearcoatRoughness!==void 0&&(i.clearcoatRoughness=this.clearcoatRoughness),this.clearcoatMap&&this.clearcoatMap.isTexture&&(i.clearcoatMap=this.clearcoatMap.toJSON(e).uuid),this.clearcoatRoughnessMap&&this.clearcoatRoughnessMap.isTexture&&(i.clearcoatRoughnessMap=this.clearcoatRoughnessMap.toJSON(e).uuid),this.clearcoatNormalMap&&this.clearcoatNormalMap.isTexture&&(i.clearcoatNormalMap=this.clearcoatNormalMap.toJSON(e).uuid,i.clearcoatNormalScale=this.clearcoatNormalScale.toArray()),this.sheenColorMap&&this.sheenColorMap.isTexture&&(i.sheenColorMap=this.sheenColorMap.toJSON(e).uuid),this.sheenRoughnessMap&&this.sheenRoughnessMap.isTexture&&(i.sheenRoughnessMap=this.sheenRoughnessMap.toJSON(e).uuid),this.dispersion!==void 0&&(i.dispersion=this.dispersion),this.iridescence!==void 0&&(i.iridescence=this.iridescence),this.iridescenceIOR!==void 0&&(i.iridescenceIOR=this.iridescenceIOR),this.iridescenceThicknessRange!==void 0&&(i.iridescenceThicknessRange=this.iridescenceThicknessRange),this.iridescenceMap&&this.iridescenceMap.isTexture&&(i.iridescenceMap=this.iridescenceMap.toJSON(e).uuid),this.iridescenceThicknessMap&&this.iridescenceThicknessMap.isTexture&&(i.iridescenceThicknessMap=this.iridescenceThicknessMap.toJSON(e).uuid),this.anisotropy!==void 0&&(i.anisotropy=this.anisotropy),this.anisotropyRotation!==void 0&&(i.anisotropyRotation=this.anisotropyRotation),this.anisotropyMap&&this.anisotropyMap.isTexture&&(i.anisotropyMap=this.anisotropyMap.toJSON(e).uuid),this.map&&this.map.isTexture&&(i.map=this.map.toJSON(e).uuid),this.matcap&&this.matcap.isTexture&&(i.matcap=this.matcap.toJSON(e).uuid),this.alphaMap&&this.alphaMap.isTexture&&(i.alphaMap=this.alphaMap.toJSON(e).uuid),this.lightMap&&this.lightMap.isTexture&&(i.lightMap=this.lightMap.toJSON(e).uuid,i.lightMapIntensity=this.lightMapIntensity),this.aoMap&&this.aoMap.isTexture&&(i.aoMap=this.aoMap.toJSON(e).uuid,i.aoMapIntensity=this.aoMapIntensity),this.bumpMap&&this.bumpMap.isTexture&&(i.bumpMap=this.bumpMap.toJSON(e).uuid,i.bumpScale=this.bumpScale),this.normalMap&&this.normalMap.isTexture&&(i.normalMap=this.normalMap.toJSON(e).uuid,i.normalMapType=this.normalMapType,i.normalScale=this.normalScale.toArray()),this.displacementMap&&this.displacementMap.isTexture&&(i.displacementMap=this.displacementMap.toJSON(e).uuid,i.displacementScale=this.displacementScale,i.displacementBias=this.displacementBias),this.roughnessMap&&this.roughnessMap.isTexture&&(i.roughnessMap=this.roughnessMap.toJSON(e).uuid),this.metalnessMap&&this.metalnessMap.isTexture&&(i.metalnessMap=this.metalnessMap.toJSON(e).uuid),this.emissiveMap&&this.emissiveMap.isTexture&&(i.emissiveMap=this.emissiveMap.toJSON(e).uuid),this.specularMap&&this.specularMap.isTexture&&(i.specularMap=this.specularMap.toJSON(e).uuid),this.specularIntensityMap&&this.specularIntensityMap.isTexture&&(i.specularIntensityMap=this.specularIntensityMap.toJSON(e).uuid),this.specularColorMap&&this.specularColorMap.isTexture&&(i.specularColorMap=this.specularColorMap.toJSON(e).uuid),this.envMap&&this.envMap.isTexture&&(i.envMap=this.envMap.toJSON(e).uuid,this.combine!==void 0&&(i.combine=this.combine)),this.envMapRotation!==void 0&&(i.envMapRotation=this.envMapRotation.toArray()),this.envMapIntensity!==void 0&&(i.envMapIntensity=this.envMapIntensity),this.reflectivity!==void 0&&(i.reflectivity=this.reflectivity),this.refractionRatio!==void 0&&(i.refractionRatio=this.refractionRatio),this.gradientMap&&this.gradientMap.isTexture&&(i.gradientMap=this.gradientMap.toJSON(e).uuid),this.transmission!==void 0&&(i.transmission=this.transmission),this.transmissionMap&&this.transmissionMap.isTexture&&(i.transmissionMap=this.transmissionMap.toJSON(e).uuid),this.thickness!==void 0&&(i.thickness=this.thickness),this.thicknessMap&&this.thicknessMap.isTexture&&(i.thicknessMap=this.thicknessMap.toJSON(e).uuid),this.attenuationDistance!==void 0&&this.attenuationDistance!==1/0&&(i.attenuationDistance=this.attenuationDistance),this.attenuationColor!==void 0&&(i.attenuationColor=this.attenuationColor.getHex()),this.size!==void 0&&(i.size=this.size),this.shadowSide!==null&&(i.shadowSide=this.shadowSide),this.sizeAttenuation!==void 0&&(i.sizeAttenuation=this.sizeAttenuation),this.blending!==ks&&(i.blending=this.blending),this.side!==xr&&(i.side=this.side),this.vertexColors===!0&&(i.vertexColors=!0),this.opacity<1&&(i.opacity=this.opacity),this.transparent===!0&&(i.transparent=!0),this.blendSrc!==Hd&&(i.blendSrc=this.blendSrc),this.blendDst!==zd&&(i.blendDst=this.blendDst),this.blendEquation!==Xr&&(i.blendEquation=this.blendEquation),this.blendSrcAlpha!==null&&(i.blendSrcAlpha=this.blendSrcAlpha),this.blendDstAlpha!==null&&(i.blendDstAlpha=this.blendDstAlpha),this.blendEquationAlpha!==null&&(i.blendEquationAlpha=this.blendEquationAlpha),this.blendColor&&this.blendColor.isColor&&(i.blendColor=this.blendColor.getHex()),this.blendAlpha!==0&&(i.blendAlpha=this.blendAlpha),this.depthFunc!==Us&&(i.depthFunc=this.depthFunc),this.depthTest===!1&&(i.depthTest=this.depthTest),this.depthWrite===!1&&(i.depthWrite=this.depthWrite),this.colorWrite===!1&&(i.colorWrite=this.colorWrite),this.stencilWriteMask!==255&&(i.stencilWriteMask=this.stencilWriteMask),this.stencilFunc!==Lv&&(i.stencilFunc=this.stencilFunc),this.stencilRef!==0&&(i.stencilRef=this.stencilRef),this.stencilFuncMask!==255&&(i.stencilFuncMask=this.stencilFuncMask),this.stencilFail!==Ls&&(i.stencilFail=this.stencilFail),this.stencilZFail!==Ls&&(i.stencilZFail=this.stencilZFail),this.stencilZPass!==Ls&&(i.stencilZPass=this.stencilZPass),this.stencilWrite===!0&&(i.stencilWrite=this.stencilWrite),this.rotation!==void 0&&this.rotation!==0&&(i.rotation=this.rotation),this.polygonOffset===!0&&(i.polygonOffset=!0),this.polygonOffsetFactor!==0&&(i.polygonOffsetFactor=this.polygonOffsetFactor),this.polygonOffsetUnits!==0&&(i.polygonOffsetUnits=this.polygonOffsetUnits),this.linewidth!==void 0&&this.linewidth!==1&&(i.linewidth=this.linewidth),this.dashSize!==void 0&&(i.dashSize=this.dashSize),this.gapSize!==void 0&&(i.gapSize=this.gapSize),this.scale!==void 0&&(i.scale=this.scale),this.dithering===!0&&(i.dithering=!0),this.alphaTest>0&&(i.alphaTest=this.alphaTest),this.alphaHash===!0&&(i.alphaHash=!0),this.alphaToCoverage===!0&&(i.alphaToCoverage=!0),this.premultipliedAlpha===!0&&(i.premultipliedAlpha=!0),this.forceSinglePass===!0&&(i.forceSinglePass=!0),this.allowOverride===!1&&(i.allowOverride=!1),this.wireframe===!0&&(i.wireframe=!0),this.wireframeLinewidth>1&&(i.wireframeLinewidth=this.wireframeLinewidth),this.wireframeLinecap!=="round"&&(i.wireframeLinecap=this.wireframeLinecap),this.wireframeLinejoin!=="round"&&(i.wireframeLinejoin=this.wireframeLinejoin),this.flatShading===!0&&(i.flatShading=!0),this.visible===!1&&(i.visible=!1),this.toneMapped===!1&&(i.toneMapped=!1),this.fog===!1&&(i.fog=!1),Object.keys(this.userData).length>0&&(i.userData=this.userData);function r(s){let o=[];for(let a in s){let c=s[a];delete c.metadata,o.push(c)}return o}if(t){let s=r(e.textures),o=r(e.images);s.length>0&&(i.textures=s),o.length>0&&(i.images=o)}return i}clone(){return new this.constructor().copy(this)}copy(e){this.name=e.name,this.blending=e.blending,this.side=e.side,this.vertexColors=e.vertexColors,this.opacity=e.opacity,this.transparent=e.transparent,this.blendSrc=e.blendSrc,this.blendDst=e.blendDst,this.blendEquation=e.blendEquation,this.blendSrcAlpha=e.blendSrcAlpha,this.blendDstAlpha=e.blendDstAlpha,this.blendEquationAlpha=e.blendEquationAlpha,this.blendColor.copy(e.blendColor),this.blendAlpha=e.blendAlpha,this.depthFunc=e.depthFunc,this.depthTest=e.depthTest,this.depthWrite=e.depthWrite,this.stencilWriteMask=e.stencilWriteMask,this.stencilFunc=e.stencilFunc,this.stencilRef=e.stencilRef,this.stencilFuncMask=e.stencilFuncMask,this.stencilFail=e.stencilFail,this.stencilZFail=e.stencilZFail,this.stencilZPass=e.stencilZPass,this.stencilWrite=e.stencilWrite;let t=e.clippingPlanes,i=null;if(t!==null){let r=t.length;i=new Array(r);for(let s=0;s!==r;++s)i[s]=t[s].clone()}return this.clippingPlanes=i,this.clipIntersection=e.clipIntersection,this.clipShadows=e.clipShadows,this.shadowSide=e.shadowSide,this.colorWrite=e.colorWrite,this.precision=e.precision,this.polygonOffset=e.polygonOffset,this.polygonOffsetFactor=e.polygonOffsetFactor,this.polygonOffsetUnits=e.polygonOffsetUnits,this.dithering=e.dithering,this.alphaTest=e.alphaTest,this.alphaHash=e.alphaHash,this.alphaToCoverage=e.alphaToCoverage,this.premultipliedAlpha=e.premultipliedAlpha,this.forceSinglePass=e.forceSinglePass,this.allowOverride=e.allowOverride,this.visible=e.visible,this.toneMapped=e.toneMapped,this.userData=JSON.parse(JSON.stringify(e.userData)),this}dispose(){this.dispatchEvent({type:"dispose"})}set needsUpdate(e){e===!0&&this.version++}};var vr=new k,wv=new k,wd=new k,Wr=new k,Cv=new k,Cd=new k,Tv=new k,Bc=class{constructor(e=new k,t=new k(0,0,-1)){this.origin=e,this.direction=t}set(e,t){return this.origin.copy(e),this.direction.copy(t),this}copy(e){return this.origin.copy(e.origin),this.direction.copy(e.direction),this}at(e,t){return t.copy(this.origin).addScaledVector(this.direction,e)}lookAt(e){return this.direction.copy(e).sub(this.origin).normalize(),this}recast(e){return this.origin.copy(this.at(e,vr)),this}closestPointToPoint(e,t){t.subVectors(e,this.origin);let i=t.dot(this.direction);return i<0?t.copy(this.origin):t.copy(this.origin).addScaledVector(this.direction,i)}distanceToPoint(e){return Math.sqrt(this.distanceSqToPoint(e))}distanceSqToPoint(e){let t=vr.subVectors(e,this.origin).dot(this.direction);return t<0?this.origin.distanceToSquared(e):(vr.copy(this.origin).addScaledVector(this.direction,t),vr.distanceToSquared(e))}distanceSqToSegment(e,t,i,r){wv.copy(e).add(t).multiplyScalar(.5),wd.copy(t).sub(e).normalize(),Wr.copy(this.origin).sub(wv);let s=e.distanceTo(t)*.5,o=-this.direction.dot(wd),a=Wr.dot(this.direction),c=-Wr.dot(wd),l=Wr.lengthSq(),u=Math.abs(1-o*o),f,d,h,g;if(u>0)if(f=o*c-a,d=o*a-c,g=s*u,f>=0)if(d>=-g)if(d<=g){let x=1/u;f*=x,d*=x,h=f*(f+o*d+2*a)+d*(o*f+d+2*c)+l}else d=s,f=Math.max(0,-(o*d+a)),h=-f*f+d*(d+2*c)+l;else d=-s,f=Math.max(0,-(o*d+a)),h=-f*f+d*(d+2*c)+l;else d<=-g?(f=Math.max(0,-(-o*s+a)),d=f>0?-s:Math.min(Math.max(-s,-c),s),h=-f*f+d*(d+2*c)+l):d<=g?(f=0,d=Math.min(Math.max(-s,-c),s),h=d*(d+2*c)+l):(f=Math.max(0,-(o*s+a)),d=f>0?s:Math.min(Math.max(-s,-c),s),h=-f*f+d*(d+2*c)+l);else d=o>0?-s:s,f=Math.max(0,-(o*d+a)),h=-f*f+d*(d+2*c)+l;return i&&i.copy(this.origin).addScaledVector(this.direction,f),r&&r.copy(wv).addScaledVector(wd,d),h}intersectSphere(e,t){vr.subVectors(e.center,this.origin);let i=vr.dot(this.direction),r=vr.dot(vr)-i*i,s=e.radius*e.radius;if(r>s)return null;let o=Math.sqrt(s-r),a=i-o,c=i+o;return c<0?null:a<0?this.at(c,t):this.at(a,t)}intersectsSphere(e){return e.radius<0?!1:this.distanceSqToPoint(e.center)<=e.radius*e.radius}distanceToPlane(e){let t=e.normal.dot(this.direction);if(t===0)return e.distanceToPoint(this.origin)===0?0:null;let i=-(this.origin.dot(e.normal)+e.constant)/t;return i>=0?i:null}intersectPlane(e,t){let i=this.distanceToPlane(e);return i===null?null:this.at(i,t)}intersectsPlane(e){let t=e.distanceToPoint(this.origin);return t===0||e.normal.dot(this.direction)*t<0}intersectBox(e,t){let i,r,s,o,a,c,l=1/this.direction.x,u=1/this.direction.y,f=1/this.direction.z,d=this.origin;return l>=0?(i=(e.min.x-d.x)*l,r=(e.max.x-d.x)*l):(i=(e.max.x-d.x)*l,r=(e.min.x-d.x)*l),u>=0?(s=(e.min.y-d.y)*u,o=(e.max.y-d.y)*u):(s=(e.max.y-d.y)*u,o=(e.min.y-d.y)*u),i>o||s>r||((s>i||isNaN(i))&&(i=s),(o<r||isNaN(r))&&(r=o),f>=0?(a=(e.min.z-d.z)*f,c=(e.max.z-d.z)*f):(a=(e.max.z-d.z)*f,c=(e.min.z-d.z)*f),i>c||a>r)||((a>i||i!==i)&&(i=a),(c<r||r!==r)&&(r=c),r<0)?null:this.at(i>=0?i:r,t)}intersectsBox(e){return this.intersectBox(e,vr)!==null}intersectTriangle(e,t,i,r,s){Cv.subVectors(t,e),Cd.subVectors(i,e),Tv.crossVectors(Cv,Cd);let o=this.direction.dot(Tv),a;if(o>0){if(r)return null;a=1}else if(o<0)a=-1,o=-o;else return null;Wr.subVectors(this.origin,e);let c=a*this.direction.dot(Cd.crossVectors(Wr,Cd));if(c<0)return null;let l=a*this.direction.dot(Cv.cross(Wr));if(l<0||c+l>o)return null;let u=-a*Wr.dot(Tv);return u<0?null:this.at(u/o,s)}applyMatrix4(e){return this.origin.applyMatrix4(e),this.direction.transformDirection(e),this}equals(e){return e.origin.equals(this.origin)&&e.direction.equals(this.direction)}clone(){return new this.constructor().copy(this)}},Vs=class extends Mr{constructor(e){super(),this.isMeshBasicMaterial=!0,this.type="MeshBasicMaterial",this.color=new ct(16777215),this.map=null,this.lightMap=null,this.lightMapIntensity=1,this.aoMap=null,this.aoMapIntensity=1,this.specularMap=null,this.alphaMap=null,this.envMap=null,this.envMapRotation=new sa,this.combine=$v,this.reflectivity=1,this.refractionRatio=.98,this.wireframe=!1,this.wireframeLinewidth=1,this.wireframeLinecap="round",this.wireframeLinejoin="round",this.fog=!0,this.setValues(e)}copy(e){return super.copy(e),this.color.copy(e.color),this.map=e.map,this.lightMap=e.lightMap,this.lightMapIntensity=e.lightMapIntensity,this.aoMap=e.aoMap,this.aoMapIntensity=e.aoMapIntensity,this.specularMap=e.specularMap,this.alphaMap=e.alphaMap,this.envMap=e.envMap,this.envMapRotation.copy(e.envMapRotation),this.combine=e.combine,this.reflectivity=e.reflectivity,this.refractionRatio=e.refractionRatio,this.wireframe=e.wireframe,this.wireframeLinewidth=e.wireframeLinewidth,this.wireframeLinecap=e.wireframeLinecap,this.wireframeLinejoin=e.wireframeLinejoin,this.fog=e.fog,this}},oS=new Lt,Os=new Bc,Td=new Bs,aS=new k,Dd=new k,Ad=new k,Id=new k,Dv=new k,Rd=new k,cS=new k,Nd=new k,tn=class extends bi{constructor(e=new Tn,t=new Vs){super(),this.isMesh=!0,this.type="Mesh",this.geometry=e,this.material=t,this.morphTargetDictionary=void 0,this.morphTargetInfluences=void 0,this.count=1,this.updateMorphTargets()}copy(e,t){return super.copy(e,t),e.morphTargetInfluences!==void 0&&(this.morphTargetInfluences=e.morphTargetInfluences.slice()),e.morphTargetDictionary!==void 0&&(this.morphTargetDictionary=Object.assign({},e.morphTargetDictionary)),this.material=Array.isArray(e.material)?e.material.slice():e.material,this.geometry=e.geometry,this}updateMorphTargets(){let t=this.geometry.morphAttributes,i=Object.keys(t);if(i.length>0){let r=t[i[0]];if(r!==void 0){this.morphTargetInfluences=[],this.morphTargetDictionary={};for(let s=0,o=r.length;s<o;s++){let a=r[s].name||String(s);this.morphTargetInfluences.push(0),this.morphTargetDictionary[a]=s}}}}getVertexPosition(e,t){let i=this.geometry,r=i.attributes.position,s=i.morphAttributes.position,o=i.morphTargetsRelative;t.fromBufferAttribute(r,e);let a=this.morphTargetInfluences;if(s&&a){Rd.set(0,0,0);for(let c=0,l=s.length;c<l;c++){let u=a[c],f=s[c];u!==0&&(Dv.fromBufferAttribute(f,e),o?Rd.addScaledVector(Dv,u):Rd.addScaledVector(Dv.sub(t),u))}t.add(Rd)}return t}raycast(e,t){let i=this.geometry,r=this.material,s=this.matrixWorld;r!==void 0&&(i.boundingSphere===null&&i.computeBoundingSphere(),Td.copy(i.boundingSphere),Td.applyMatrix4(s),Os.copy(e.ray).recast(e.near),!(Td.containsPoint(Os.origin)===!1&&(Os.intersectSphere(Td,aS)===null||Os.origin.distanceToSquared(aS)>(e.far-e.near)**2))&&(oS.copy(s).invert(),Os.copy(e.ray).applyMatrix4(oS),!(i.boundingBox!==null&&Os.intersectsBox(i.boundingBox)===!1)&&this._computeIntersections(e,t,Os)))}_computeIntersections(e,t,i){let r,s=this.geometry,o=this.material,a=s.index,c=s.attributes.position,l=s.attributes.uv,u=s.attributes.uv1,f=s.attributes.normal,d=s.groups,h=s.drawRange;if(a!==null)if(Array.isArray(o))for(let g=0,x=d.length;g<x;g++){let m=d[g],p=o[m.materialIndex],b=Math.max(m.start,h.start),w=Math.min(a.count,Math.min(m.start+m.count,h.start+h.count));for(let S=b,D=w;S<D;S+=3){let E=a.getX(S),A=a.getX(S+1),y=a.getX(S+2);r=Pd(this,p,e,i,l,u,f,E,A,y),r&&(r.faceIndex=Math.floor(S/3),r.face.materialIndex=m.materialIndex,t.push(r))}}else{let g=Math.max(0,h.start),x=Math.min(a.count,h.start+h.count);for(let m=g,p=x;m<p;m+=3){let b=a.getX(m),w=a.getX(m+1),S=a.getX(m+2);r=Pd(this,o,e,i,l,u,f,b,w,S),r&&(r.faceIndex=Math.floor(m/3),t.push(r))}}else if(c!==void 0)if(Array.isArray(o))for(let g=0,x=d.length;g<x;g++){let m=d[g],p=o[m.materialIndex],b=Math.max(m.start,h.start),w=Math.min(c.count,Math.min(m.start+m.count,h.start+h.count));for(let S=b,D=w;S<D;S+=3){let E=S,A=S+1,y=S+2;r=Pd(this,p,e,i,l,u,f,E,A,y),r&&(r.faceIndex=Math.floor(S/3),r.face.materialIndex=m.materialIndex,t.push(r))}}else{let g=Math.max(0,h.start),x=Math.min(c.count,h.start+h.count);for(let m=g,p=x;m<p;m+=3){let b=m,w=m+1,S=m+2;r=Pd(this,o,e,i,l,u,f,b,w,S),r&&(r.faceIndex=Math.floor(m/3),t.push(r))}}}};function kN(n,e,t,i,r,s,o,a){let c;if(e.side===mn?c=i.intersectTriangle(o,s,r,!0,a):c=i.intersectTriangle(r,s,o,e.side===xr,a),c===null)return null;Nd.copy(a),Nd.applyMatrix4(n.matrixWorld);let l=t.ray.origin.distanceTo(Nd);return l<t.near||l>t.far?null:{distance:l,point:Nd.clone(),object:n}}function Pd(n,e,t,i,r,s,o,a,c,l){n.getVertexPosition(a,Dd),n.getVertexPosition(c,Ad),n.getVertexPosition(l,Id);let u=kN(n,e,t,i,Dd,Ad,Id,cS);if(u){let f=new k;qr.getBarycoord(cS,Dd,Ad,Id,f),r&&(u.uv=qr.getInterpolatedAttribute(r,a,c,l,f,new gt)),s&&(u.uv1=qr.getInterpolatedAttribute(s,a,c,l,f,new gt)),o&&(u.normal=qr.getInterpolatedAttribute(o,a,c,l,f,new k),u.normal.dot(i.direction)>0&&u.normal.multiplyScalar(-1));let d={a,b:c,c:l,normal:new k,materialIndex:0};qr.getNormal(Dd,Ad,Id,d.normal),u.face=d,u.barycoord=f}return u}var sf=class extends Er{constructor(e=null,t=1,i=1,r,s,o,a,c,l=ln,u=ln,f,d){super(null,o,a,c,l,u,r,s,f,d),this.isDataTexture=!0,this.image={data:e,width:t,height:i},this.generateMipmaps=!1,this.flipY=!1,this.unpackAlignment=1}};var Av=new k,UN=new k,BN=new Be,Ui=class{constructor(e=new k(1,0,0),t=0){this.isPlane=!0,this.normal=e,this.constant=t}set(e,t){return this.normal.copy(e),this.constant=t,this}setComponents(e,t,i,r){return this.normal.set(e,t,i),this.constant=r,this}setFromNormalAndCoplanarPoint(e,t){return this.normal.copy(e),this.constant=-t.dot(this.normal),this}setFromCoplanarPoints(e,t,i){let r=Av.subVectors(i,t).cross(UN.subVectors(e,t)).normalize();return this.setFromNormalAndCoplanarPoint(r,e),this}copy(e){return this.normal.copy(e.normal),this.constant=e.constant,this}normalize(){let e=1/this.normal.length();return this.normal.multiplyScalar(e),this.constant*=e,this}negate(){return this.constant*=-1,this.normal.negate(),this}distanceToPoint(e){return this.normal.dot(e)+this.constant}distanceToSphere(e){return this.distanceToPoint(e.center)-e.radius}projectPoint(e,t){return t.copy(e).addScaledVector(this.normal,-this.distanceToPoint(e))}intersectLine(e,t,i=!0){let r=e.delta(Av),s=this.normal.dot(r);if(s===0)return this.distanceToPoint(e.start)===0?t.copy(e.start):null;let o=-(e.start.dot(this.normal)+this.constant)/s;return i===!0&&(o<0||o>1)?null:t.copy(e.start).addScaledVector(r,o)}intersectsLine(e){let t=this.distanceToPoint(e.start),i=this.distanceToPoint(e.end);return t<0&&i>0||i<0&&t>0}intersectsBox(e){return e.intersectsPlane(this)}intersectsSphere(e){return e.intersectsPlane(this)}coplanarPoint(e){return e.copy(this.normal).multiplyScalar(-this.constant)}applyMatrix4(e,t){let i=t||BN.getNormalMatrix(e),r=this.coplanarPoint(Av).applyMatrix4(e),s=this.normal.applyMatrix3(i).normalize();return this.constant=-r.dot(s),this}translate(e){return this.constant-=e.dot(this.normal),this}equals(e){return e.normal.equals(this.normal)&&e.constant===this.constant}clone(){return new this.constructor().copy(this)}},Fs=new Bs,VN=new gt(.5,.5),Od=new k,aa=class{constructor(e=new Ui,t=new Ui,i=new Ui,r=new Ui,s=new Ui,o=new Ui){this.planes=[e,t,i,r,s,o]}set(e,t,i,r,s,o){let a=this.planes;return a[0].copy(e),a[1].copy(t),a[2].copy(i),a[3].copy(r),a[4].copy(s),a[5].copy(o),this}copy(e){let t=this.planes;for(let i=0;i<6;i++)t[i].copy(e.planes[i]);return this}setFromProjectionMatrix(e,t=Mi,i=!1){let r=this.planes,s=e.elements,o=s[0],a=s[1],c=s[2],l=s[3],u=s[4],f=s[5],d=s[6],h=s[7],g=s[8],x=s[9],m=s[10],p=s[11],b=s[12],w=s[13],S=s[14],D=s[15];if(r[0].setComponents(l-o,h-u,p-g,D-b).normalize(),r[1].setComponents(l+o,h+u,p+g,D+b).normalize(),r[2].setComponents(l+a,h+f,p+x,D+w).normalize(),r[3].setComponents(l-a,h-f,p-x,D-w).normalize(),i)r[4].setComponents(c,d,m,S).normalize(),r[5].setComponents(l-c,h-d,p-m,D-S).normalize();else if(r[4].setComponents(l-c,h-d,p-m,D-S).normalize(),t===Mi)r[5].setComponents(l+c,h+d,p+m,D+S).normalize();else if(t===na)r[5].setComponents(c,d,m,S).normalize();else throw new Error("THREE.Frustum.setFromProjectionMatrix(): Invalid coordinate system: "+t);return this}intersectsObject(e){if(e.boundingSphere!==void 0)e.boundingSphere===null&&e.computeBoundingSphere(),Fs.copy(e.boundingSphere).applyMatrix4(e.matrixWorld);else{let t=e.geometry;t.boundingSphere===null&&t.computeBoundingSphere(),Fs.copy(t.boundingSphere).applyMatrix4(e.matrixWorld)}return this.intersectsSphere(Fs)}intersectsSprite(e){Fs.center.set(0,0,0);let t=VN.distanceTo(e.center);return Fs.radius=.7071067811865476+t,Fs.applyMatrix4(e.matrixWorld),this.intersectsSphere(Fs)}intersectsSphere(e){let t=this.planes,i=e.center,r=-e.radius;for(let s=0;s<6;s++)if(t[s].distanceToPoint(i)<r)return!1;return!0}intersectsBox(e){let t=this.planes;for(let i=0;i<6;i++){let r=t[i];if(Od.x=r.normal.x>0?e.max.x:e.min.x,Od.y=r.normal.y>0?e.max.y:e.min.y,Od.z=r.normal.z>0?e.max.z:e.min.z,r.distanceToPoint(Od)<0)return!1}return!0}containsPoint(e){let t=this.planes;for(let i=0;i<6;i++)if(t[i].distanceToPoint(e)<0)return!1;return!0}clone(){return new this.constructor().copy(this)}};var Hs=class extends Mr{constructor(e){super(),this.isPointsMaterial=!0,this.type="PointsMaterial",this.color=new ct(16777215),this.map=null,this.alphaMap=null,this.size=1,this.sizeAttenuation=!0,this.fog=!0,this.setValues(e)}copy(e){return super.copy(e),this.color.copy(e.color),this.map=e.map,this.alphaMap=e.alphaMap,this.size=e.size,this.sizeAttenuation=e.sizeAttenuation,this.fog=e.fog,this}},lS=new Lt,Uv=new Bc,Fd=new Bs,Ld=new k,ca=class extends bi{constructor(e=new Tn,t=new Hs){super(),this.isPoints=!0,this.type="Points",this.geometry=e,this.material=t,this.morphTargetDictionary=void 0,this.morphTargetInfluences=void 0,this.updateMorphTargets()}copy(e,t){return super.copy(e,t),this.material=Array.isArray(e.material)?e.material.slice():e.material,this.geometry=e.geometry,this}raycast(e,t){let i=this.geometry,r=this.matrixWorld,s=e.params.Points.threshold,o=i.drawRange;if(i.boundingSphere===null&&i.computeBoundingSphere(),Fd.copy(i.boundingSphere),Fd.applyMatrix4(r),Fd.radius+=s,e.ray.intersectsSphere(Fd)===!1)return;lS.copy(r).invert(),Uv.copy(e.ray).applyMatrix4(lS);let a=s/((this.scale.x+this.scale.y+this.scale.z)/3),c=a*a,l=i.index,f=i.attributes.position;if(l!==null){let d=Math.max(0,o.start),h=Math.min(l.count,o.start+o.count);for(let g=d,x=h;g<x;g++){let m=l.getX(g);Ld.fromBufferAttribute(f,m),uS(Ld,m,c,r,e,t,this)}}else{let d=Math.max(0,o.start),h=Math.min(f.count,o.start+o.count);for(let g=d,x=h;g<x;g++)Ld.fromBufferAttribute(f,g),uS(Ld,g,c,r,e,t,this)}}updateMorphTargets(){let t=this.geometry.morphAttributes,i=Object.keys(t);if(i.length>0){let r=t[i[0]];if(r!==void 0){this.morphTargetInfluences=[],this.morphTargetDictionary={};for(let s=0,o=r.length;s<o;s++){let a=r[s].name||String(s);this.morphTargetInfluences.push(0),this.morphTargetDictionary[a]=s}}}}};function uS(n,e,t,i,r,s,o){let a=Uv.distanceSqToPoint(n);if(a<t){let c=new k;Uv.closestPointToPoint(n,c),c.applyMatrix4(i);let l=r.ray.origin.distanceTo(c);if(l<r.near||l>r.far)return;s.push({distance:l,distanceToRay:Math.sqrt(a),point:c,index:e,face:null,faceIndex:null,barycoord:null,object:o})}}var Vc=class extends Er{constructor(e=[],t=ts,i,r,s,o,a,c,l,u){super(e,t,i,r,s,o,a,c,l,u),this.isCubeTexture=!0,this.flipY=!1}get images(){return this.image}set images(e){this.image=e}};var br=class extends Er{constructor(e,t,i=Ei,r,s,o,a=ln,c=ln,l,u=Vi,f=1){if(u!==Vi&&u!==is)throw new Error("DepthTexture format must be either THREE.DepthFormat or THREE.DepthStencilFormat");let d={width:e,height:t,depth:f};super(d,r,s,o,a,c,u,i,l),this.isDepthTexture=!0,this.flipY=!1,this.generateMipmaps=!1,this.compareFunction=null}copy(e){return super.copy(e),this.source=new ra(Object.assign({},e.image)),this.compareFunction=e.compareFunction,this}toJSON(e){let t=super.toJSON(e);return this.compareFunction!==null&&(t.compareFunction=this.compareFunction),t}},of=class extends br{constructor(e,t=Ei,i=ts,r,s,o=ln,a=ln,c,l=Vi){let u={width:e,height:e,depth:1},f=[u,u,u,u,u,u];super(e,e,t,i,r,s,o,a,c,l),this.image=f,this.isCubeDepthTexture=!0,this.isCubeTexture=!0}get images(){return this.image}set images(e){this.image=e}},Hc=class extends Er{constructor(e=null){super(),this.sourceTexture=e,this.isExternalTexture=!0}copy(e){return super.copy(e),this.sourceTexture=e.sourceTexture,this}},Zr=class n extends Tn{constructor(e=1,t=1,i=1,r=1,s=1,o=1){super(),this.type="BoxGeometry",this.parameters={width:e,height:t,depth:i,widthSegments:r,heightSegments:s,depthSegments:o};let a=this;r=Math.floor(r),s=Math.floor(s),o=Math.floor(o);let c=[],l=[],u=[],f=[],d=0,h=0;g("z","y","x",-1,-1,i,t,e,o,s,0),g("z","y","x",1,-1,i,t,-e,o,s,1),g("x","z","y",1,1,e,i,t,r,o,2),g("x","z","y",1,-1,e,i,-t,r,o,3),g("x","y","z",1,-1,e,t,i,r,s,4),g("x","y","z",-1,-1,e,t,-i,r,s,5),this.setIndex(c),this.setAttribute("position",new cn(l,3)),this.setAttribute("normal",new cn(u,3)),this.setAttribute("uv",new cn(f,2));function g(x,m,p,b,w,S,D,E,A,y,C){let P=S/A,T=D/y,F=S/2,G=D/2,W=E/2,N=A+1,H=y+1,U=0,ee=0,te=new k;for(let he=0;he<H;he++){let Se=he*T-G;for(let De=0;De<N;De++){let pt=De*P-F;te[x]=pt*b,te[m]=Se*w,te[p]=W,l.push(te.x,te.y,te.z),te[x]=0,te[m]=0,te[p]=E>0?1:-1,u.push(te.x,te.y,te.z),f.push(De/A),f.push(1-he/y),U+=1}}for(let he=0;he<y;he++)for(let Se=0;Se<A;Se++){let De=d+Se+N*he,pt=d+Se+N*(he+1),Mt=d+(Se+1)+N*(he+1),$e=d+(Se+1)+N*he;c.push(De,pt,$e),c.push(pt,Mt,$e),ee+=6}a.addGroup(h,ee,C),h+=ee,d+=U}}copy(e){return super.copy(e),this.parameters=Object.assign({},e.parameters),this}static fromJSON(e){return new n(e.width,e.height,e.depth,e.widthSegments,e.heightSegments,e.depthSegments)}};var la=class n extends Tn{constructor(e=1,t=1,i=1,r=32,s=1,o=!1,a=0,c=Math.PI*2){super(),this.type="CylinderGeometry",this.parameters={radiusTop:e,radiusBottom:t,height:i,radialSegments:r,heightSegments:s,openEnded:o,thetaStart:a,thetaLength:c};let l=this;r=Math.floor(r),s=Math.floor(s);let u=[],f=[],d=[],h=[],g=0,x=[],m=i/2,p=0;b(),o===!1&&(e>0&&w(!0),t>0&&w(!1)),this.setIndex(u),this.setAttribute("position",new cn(f,3)),this.setAttribute("normal",new cn(d,3)),this.setAttribute("uv",new cn(h,2));function b(){let S=new k,D=new k,E=0,A=(t-e)/i;for(let y=0;y<=s;y++){let C=[],P=y/s,T=P*(t-e)+e;for(let F=0;F<=r;F++){let G=F/r,W=G*c+a,N=Math.sin(W),H=Math.cos(W);D.x=T*N,D.y=-P*i+m,D.z=T*H,f.push(D.x,D.y,D.z),S.set(N,A,H).normalize(),d.push(S.x,S.y,S.z),h.push(G,1-P),C.push(g++)}x.push(C)}for(let y=0;y<r;y++)for(let C=0;C<s;C++){let P=x[C][y],T=x[C+1][y],F=x[C+1][y+1],G=x[C][y+1];(e>0||C!==0)&&(u.push(P,T,G),E+=3),(t>0||C!==s-1)&&(u.push(T,F,G),E+=3)}l.addGroup(p,E,0),p+=E}function w(S){let D=g,E=new gt,A=new k,y=0,C=S===!0?e:t,P=S===!0?1:-1;for(let F=1;F<=r;F++)f.push(0,m*P,0),d.push(0,P,0),h.push(.5,.5),g++;let T=g;for(let F=0;F<=r;F++){let W=F/r*c+a,N=Math.cos(W),H=Math.sin(W);A.x=C*H,A.y=m*P,A.z=C*N,f.push(A.x,A.y,A.z),d.push(0,P,0),E.x=N*.5+.5,E.y=H*.5*P+.5,h.push(E.x,E.y),g++}for(let F=0;F<r;F++){let G=D+F,W=T+F;S===!0?u.push(W,W+1,G):u.push(W+1,W,G),y+=3}l.addGroup(p,y,S===!0?1:2),p+=y}}copy(e){return super.copy(e),this.parameters=Object.assign({},e.parameters),this}static fromJSON(e){return new n(e.radiusTop,e.radiusBottom,e.height,e.radialSegments,e.heightSegments,e.openEnded,e.thetaStart,e.thetaLength)}};var zc=class n extends Tn{constructor(e=1,t=1,i=1,r=1){super(),this.type="PlaneGeometry",this.parameters={width:e,height:t,widthSegments:i,heightSegments:r};let s=e/2,o=t/2,a=Math.floor(i),c=Math.floor(r),l=a+1,u=c+1,f=e/a,d=t/c,h=[],g=[],x=[],m=[];for(let p=0;p<u;p++){let b=p*d-o;for(let w=0;w<l;w++){let S=w*f-s;g.push(S,-b,0),x.push(0,0,1),m.push(w/a),m.push(1-p/c)}}for(let p=0;p<c;p++)for(let b=0;b<a;b++){let w=b+l*p,S=b+l*(p+1),D=b+1+l*(p+1),E=b+1+l*p;h.push(w,S,E),h.push(S,D,E)}this.setIndex(h),this.setAttribute("position",new cn(g,3)),this.setAttribute("normal",new cn(x,3)),this.setAttribute("uv",new cn(m,2))}copy(e){return super.copy(e),this.parameters=Object.assign({},e.parameters),this}static fromJSON(e){return new n(e.width,e.height,e.widthSegments,e.heightSegments)}};var ua=class n extends Tn{constructor(e=1,t=32,i=16,r=0,s=Math.PI*2,o=0,a=Math.PI){super(),this.type="SphereGeometry",this.parameters={radius:e,widthSegments:t,heightSegments:i,phiStart:r,phiLength:s,thetaStart:o,thetaLength:a},t=Math.max(3,Math.floor(t)),i=Math.max(2,Math.floor(i));let c=Math.min(o+a,Math.PI),l=0,u=[],f=new k,d=new k,h=[],g=[],x=[],m=[];for(let p=0;p<=i;p++){let b=[],w=p/i,S=0;p===0&&o===0?S=.5/t:p===i&&c===Math.PI&&(S=-.5/t);for(let D=0;D<=t;D++){let E=D/t;f.x=-e*Math.cos(r+E*s)*Math.sin(o+w*a),f.y=e*Math.cos(o+w*a),f.z=e*Math.sin(r+E*s)*Math.sin(o+w*a),g.push(f.x,f.y,f.z),d.copy(f).normalize(),x.push(d.x,d.y,d.z),m.push(E+S,1-w),b.push(l++)}u.push(b)}for(let p=0;p<i;p++)for(let b=0;b<t;b++){let w=u[p][b+1],S=u[p][b],D=u[p+1][b],E=u[p+1][b+1];(p!==0||o>0)&&h.push(w,S,E),(p!==i-1||c<Math.PI)&&h.push(S,D,E)}this.setIndex(h),this.setAttribute("position",new cn(g,3)),this.setAttribute("normal",new cn(x,3)),this.setAttribute("uv",new cn(m,2))}copy(e){return super.copy(e),this.parameters=Object.assign({},e.parameters),this}static fromJSON(e){return new n(e.radius,e.widthSegments,e.heightSegments,e.phiStart,e.phiLength,e.thetaStart,e.thetaLength)}};function Gs(n){let e={};for(let t in n){e[t]={};for(let i in n[t]){let r=n[t][i];if(dS(r))r.isRenderTargetTexture?(Oe("UniformsUtils: Textures of render targets cannot be cloned via cloneUniforms() or mergeUniforms()."),e[t][i]=null):e[t][i]=r.clone();else if(Array.isArray(r))if(dS(r[0])){let s=[];for(let o=0,a=r.length;o<a;o++)s[o]=r[o].clone();e[t][i]=s}else e[t][i]=r.slice();else e[t][i]=r}}return e}function Dn(n){let e={};for(let t=0;t<n.length;t++){let i=Gs(n[t]);for(let r in i)e[r]=i[r]}return e}function dS(n){return n&&(n.isColor||n.isMatrix3||n.isMatrix4||n.isVector2||n.isVector3||n.isVector4||n.isTexture||n.isQuaternion)}function HN(n){let e=[];for(let t=0;t<n.length;t++)e.push(n[t].clone());return e}function ly(n){let e=n.getRenderTarget();return e===null?n.outputColorSpace:e.isXRRenderTarget===!0?e.texture.colorSpace:at.workingColorSpace}var QS={clone:Gs,merge:Dn},zN=`void main() {
	gl_Position = projectionMatrix * modelViewMatrix * vec4( position, 1.0 );
}`,GN=`void main() {
	gl_FragColor = vec4( 1.0, 0.0, 0.0, 1.0 );
}`,Xn=class extends Mr{constructor(e){super(),this.isShaderMaterial=!0,this.type="ShaderMaterial",this.defines={},this.uniforms={},this.uniformsGroups=[],this.vertexShader=zN,this.fragmentShader=GN,this.linewidth=1,this.wireframe=!1,this.wireframeLinewidth=1,this.fog=!1,this.lights=!1,this.clipping=!1,this.forceSinglePass=!0,this.extensions={clipCullDistance:!1,multiDraw:!1},this.defaultAttributeValues={color:[1,1,1],uv:[0,0],uv1:[0,0]},this.index0AttributeName=void 0,this.uniformsNeedUpdate=!1,this.glslVersion=null,e!==void 0&&this.setValues(e)}copy(e){return super.copy(e),this.fragmentShader=e.fragmentShader,this.vertexShader=e.vertexShader,this.uniforms=Gs(e.uniforms),this.uniformsGroups=HN(e.uniformsGroups),this.defines=Object.assign({},e.defines),this.wireframe=e.wireframe,this.wireframeLinewidth=e.wireframeLinewidth,this.fog=e.fog,this.lights=e.lights,this.clipping=e.clipping,this.extensions=Object.assign({},e.extensions),this.glslVersion=e.glslVersion,this.defaultAttributeValues=Object.assign({},e.defaultAttributeValues),this.index0AttributeName=e.index0AttributeName,this.uniformsNeedUpdate=e.uniformsNeedUpdate,this}toJSON(e){let t=super.toJSON(e);t.glslVersion=this.glslVersion,t.uniforms={};for(let r in this.uniforms){let o=this.uniforms[r].value;o&&o.isTexture?t.uniforms[r]={type:"t",value:o.toJSON(e).uuid}:o&&o.isColor?t.uniforms[r]={type:"c",value:o.getHex()}:o&&o.isVector2?t.uniforms[r]={type:"v2",value:o.toArray()}:o&&o.isVector3?t.uniforms[r]={type:"v3",value:o.toArray()}:o&&o.isVector4?t.uniforms[r]={type:"v4",value:o.toArray()}:o&&o.isMatrix3?t.uniforms[r]={type:"m3",value:o.toArray()}:o&&o.isMatrix4?t.uniforms[r]={type:"m4",value:o.toArray()}:t.uniforms[r]={value:o}}Object.keys(this.defines).length>0&&(t.defines=this.defines),t.vertexShader=this.vertexShader,t.fragmentShader=this.fragmentShader,t.lights=this.lights,t.clipping=this.clipping;let i={};for(let r in this.extensions)this.extensions[r]===!0&&(i[r]=!0);return Object.keys(i).length>0&&(t.extensions=i),t}},af=class extends Xn{constructor(e){super(e),this.isRawShaderMaterial=!0,this.type="RawShaderMaterial"}},Jr=class extends Mr{constructor(e){super(),this.isMeshStandardMaterial=!0,this.type="MeshStandardMaterial",this.defines={STANDARD:""},this.color=new ct(16777215),this.roughness=1,this.metalness=0,this.map=null,this.lightMap=null,this.lightMapIntensity=1,this.aoMap=null,this.aoMapIntensity=1,this.emissive=new ct(0),this.emissiveIntensity=1,this.emissiveMap=null,this.bumpMap=null,this.bumpScale=1,this.normalMap=null,this.normalMapType=ah,this.normalScale=new gt(1,1),this.displacementMap=null,this.displacementScale=1,this.displacementBias=0,this.roughnessMap=null,this.metalnessMap=null,this.alphaMap=null,this.envMap=null,this.envMapRotation=new sa,this.envMapIntensity=1,this.wireframe=!1,this.wireframeLinewidth=1,this.wireframeLinecap="round",this.wireframeLinejoin="round",this.flatShading=!1,this.fog=!0,this.setValues(e)}copy(e){return super.copy(e),this.defines={STANDARD:""},this.color.copy(e.color),this.roughness=e.roughness,this.metalness=e.metalness,this.map=e.map,this.lightMap=e.lightMap,this.lightMapIntensity=e.lightMapIntensity,this.aoMap=e.aoMap,this.aoMapIntensity=e.aoMapIntensity,this.emissive.copy(e.emissive),this.emissiveMap=e.emissiveMap,this.emissiveIntensity=e.emissiveIntensity,this.bumpMap=e.bumpMap,this.bumpScale=e.bumpScale,this.normalMap=e.normalMap,this.normalMapType=e.normalMapType,this.normalScale.copy(e.normalScale),this.displacementMap=e.displacementMap,this.displacementScale=e.displacementScale,this.displacementBias=e.displacementBias,this.roughnessMap=e.roughnessMap,this.metalnessMap=e.metalnessMap,this.alphaMap=e.alphaMap,this.envMap=e.envMap,this.envMapRotation.copy(e.envMapRotation),this.envMapIntensity=e.envMapIntensity,this.wireframe=e.wireframe,this.wireframeLinewidth=e.wireframeLinewidth,this.wireframeLinecap=e.wireframeLinecap,this.wireframeLinejoin=e.wireframeLinejoin,this.flatShading=e.flatShading,this.fog=e.fog,this}};var cf=class extends Mr{constructor(e){super(),this.isMeshDepthMaterial=!0,this.type="MeshDepthMaterial",this.depthPacking=VS,this.map=null,this.alphaMap=null,this.displacementMap=null,this.displacementScale=1,this.displacementBias=0,this.wireframe=!1,this.wireframeLinewidth=1,this.setValues(e)}copy(e){return super.copy(e),this.depthPacking=e.depthPacking,this.map=e.map,this.alphaMap=e.alphaMap,this.displacementMap=e.displacementMap,this.displacementScale=e.displacementScale,this.displacementBias=e.displacementBias,this.wireframe=e.wireframe,this.wireframeLinewidth=e.wireframeLinewidth,this}},lf=class extends Mr{constructor(e){super(),this.isMeshDistanceMaterial=!0,this.type="MeshDistanceMaterial",this.map=null,this.alphaMap=null,this.displacementMap=null,this.displacementScale=1,this.displacementBias=0,this.setValues(e)}copy(e){return super.copy(e),this.map=e.map,this.alphaMap=e.alphaMap,this.displacementMap=e.displacementMap,this.displacementScale=e.displacementScale,this.displacementBias=e.displacementBias,this}};function kd(n,e){return!n||n.constructor===e?n:typeof e.BYTES_PER_ELEMENT=="number"?new e(n):Array.prototype.slice.call(n)}var Kr=class{constructor(e,t,i,r){this.parameterPositions=e,this._cachedIndex=0,this.resultBuffer=r!==void 0?r:new t.constructor(i),this.sampleValues=t,this.valueSize=i,this.settings=null,this.DefaultSettings_={}}evaluate(e){let t=this.parameterPositions,i=this._cachedIndex,r=t[i],s=t[i-1];n:{e:{let o;t:{i:if(!(e<r)){for(let a=i+2;;){if(r===void 0){if(e<s)break i;return i=t.length,this._cachedIndex=i,this.copySampleValue_(i-1)}if(i===a)break;if(s=r,r=t[++i],e<r)break e}o=t.length;break t}if(!(e>=s)){let a=t[1];e<a&&(i=2,s=a);for(let c=i-2;;){if(s===void 0)return this._cachedIndex=0,this.copySampleValue_(0);if(i===c)break;if(r=s,s=t[--i-1],e>=s)break e}o=i,i=0;break t}break n}for(;i<o;){let a=i+o>>>1;e<t[a]?o=a:i=a+1}if(r=t[i],s=t[i-1],s===void 0)return this._cachedIndex=0,this.copySampleValue_(0);if(r===void 0)return i=t.length,this._cachedIndex=i,this.copySampleValue_(i-1)}this._cachedIndex=i,this.intervalChanged_(i,s,r)}return this.interpolate_(i,s,e,r)}getSettings_(){return this.settings||this.DefaultSettings_}copySampleValue_(e){let t=this.resultBuffer,i=this.sampleValues,r=this.valueSize,s=e*r;for(let o=0;o!==r;++o)t[o]=i[s+o];return t}interpolate_(){throw new Error("call to abstract method")}intervalChanged_(){}},uf=class extends Kr{constructor(e,t,i,r){super(e,t,i,r),this._weightPrev=-0,this._offsetPrev=-0,this._weightNext=-0,this._offsetNext=-0,this.DefaultSettings_={endingStart:Pv,endingEnd:Pv}}intervalChanged_(e,t,i){let r=this.parameterPositions,s=e-2,o=e+1,a=r[s],c=r[o];if(a===void 0)switch(this.getSettings_().endingStart){case Ov:s=e,a=2*t-i;break;case Fv:s=r.length-2,a=t+r[s]-r[s+1];break;default:s=e,a=i}if(c===void 0)switch(this.getSettings_().endingEnd){case Ov:o=e,c=2*i-t;break;case Fv:o=1,c=i+r[1]-r[0];break;default:o=e-1,c=t}let l=(i-t)*.5,u=this.valueSize;this._weightPrev=l/(t-a),this._weightNext=l/(c-i),this._offsetPrev=s*u,this._offsetNext=o*u}interpolate_(e,t,i,r){let s=this.resultBuffer,o=this.sampleValues,a=this.valueSize,c=e*a,l=c-a,u=this._offsetPrev,f=this._offsetNext,d=this._weightPrev,h=this._weightNext,g=(i-t)/(r-t),x=g*g,m=x*g,p=-d*m+2*d*x-d*g,b=(1+d)*m+(-1.5-2*d)*x+(-.5+d)*g+1,w=(-1-h)*m+(1.5+h)*x+.5*g,S=h*m-h*x;for(let D=0;D!==a;++D)s[D]=p*o[u+D]+b*o[l+D]+w*o[c+D]+S*o[f+D];return s}},df=class extends Kr{constructor(e,t,i,r){super(e,t,i,r)}interpolate_(e,t,i,r){let s=this.resultBuffer,o=this.sampleValues,a=this.valueSize,c=e*a,l=c-a,u=(i-t)/(r-t),f=1-u;for(let d=0;d!==a;++d)s[d]=o[l+d]*f+o[c+d]*u;return s}},ff=class extends Kr{constructor(e,t,i,r){super(e,t,i,r)}interpolate_(e){return this.copySampleValue_(e-1)}},hf=class extends Kr{interpolate_(e,t,i,r){let s=this.resultBuffer,o=this.sampleValues,a=this.valueSize,c=e*a,l=c-a,u=this.settings||this.DefaultSettings_,f=u.inTangents,d=u.outTangents;if(!f||!d){let x=(i-t)/(r-t),m=1-x;for(let p=0;p!==a;++p)s[p]=o[l+p]*m+o[c+p]*x;return s}let h=a*2,g=e-1;for(let x=0;x!==a;++x){let m=o[l+x],p=o[c+x],b=g*h+x*2,w=d[b],S=d[b+1],D=e*h+x*2,E=f[D],A=f[D+1],y=(i-t)/(r-t),C,P,T,F,G;for(let W=0;W<8;W++){C=y*y,P=C*y,T=1-y,F=T*T,G=F*T;let H=G*t+3*F*y*w+3*T*C*E+P*r-i;if(Math.abs(H)<1e-10)break;let U=3*F*(w-t)+6*T*y*(E-w)+3*C*(r-E);if(Math.abs(U)<1e-10)break;y=y-H/U,y=Math.max(0,Math.min(1,y))}s[x]=G*m+3*F*y*S+3*T*C*A+P*p}return s}},Yn=class{constructor(e,t,i,r){if(e===void 0)throw new Error("THREE.KeyframeTrack: track name is undefined");if(t===void 0||t.length===0)throw new Error("THREE.KeyframeTrack: no keyframes in track named "+e);this.name=e,this.times=kd(t,this.TimeBufferType),this.values=kd(i,this.ValueBufferType),this.setInterpolation(r||this.DefaultInterpolation)}static toJSON(e){let t=e.constructor,i;if(t.toJSON!==this.toJSON)i=t.toJSON(e);else{i={name:e.name,times:kd(e.times,Array),values:kd(e.values,Array)};let r=e.getInterpolation();r!==e.DefaultInterpolation&&(i.interpolation=r)}return i.type=e.ValueTypeName,i}InterpolantFactoryMethodDiscrete(e){return new ff(this.times,this.values,this.getValueSize(),e)}InterpolantFactoryMethodLinear(e){return new df(this.times,this.values,this.getValueSize(),e)}InterpolantFactoryMethodSmooth(e){return new uf(this.times,this.values,this.getValueSize(),e)}InterpolantFactoryMethodBezier(e){let t=new hf(this.times,this.values,this.getValueSize(),e);return this.settings&&(t.settings=this.settings),t}setInterpolation(e){let t;switch(e){case Ac:t=this.InterpolantFactoryMethodDiscrete;break;case Kd:t=this.InterpolantFactoryMethodLinear;break;case Vd:t=this.InterpolantFactoryMethodSmooth;break;case Nv:t=this.InterpolantFactoryMethodBezier;break}if(t===void 0){let i="unsupported interpolation for "+this.ValueTypeName+" keyframe track named "+this.name;if(this.createInterpolant===void 0)if(e!==this.DefaultInterpolation)this.setInterpolation(this.DefaultInterpolation);else throw new Error(i);return Oe("KeyframeTrack:",i),this}return this.createInterpolant=t,this}getInterpolation(){switch(this.createInterpolant){case this.InterpolantFactoryMethodDiscrete:return Ac;case this.InterpolantFactoryMethodLinear:return Kd;case this.InterpolantFactoryMethodSmooth:return Vd;case this.InterpolantFactoryMethodBezier:return Nv}}getValueSize(){return this.values.length/this.times.length}shift(e){if(e!==0){let t=this.times;for(let i=0,r=t.length;i!==r;++i)t[i]+=e}return this}scale(e){if(e!==1){let t=this.times;for(let i=0,r=t.length;i!==r;++i)t[i]*=e}return this}trim(e,t){let i=this.times,r=i.length,s=0,o=r-1;for(;s!==r&&i[s]<e;)++s;for(;o!==-1&&i[o]>t;)--o;if(++o,s!==0||o!==r){s>=o&&(o=Math.max(o,1),s=o-1);let a=this.getValueSize();this.times=i.slice(s,o),this.values=this.values.slice(s*a,o*a)}return this}validate(){let e=!0,t=this.getValueSize();t-Math.floor(t)!==0&&(Le("KeyframeTrack: Invalid value size in track.",this),e=!1);let i=this.times,r=this.values,s=i.length;s===0&&(Le("KeyframeTrack: Track is empty.",this),e=!1);let o=null;for(let a=0;a!==s;a++){let c=i[a];if(typeof c=="number"&&isNaN(c)){Le("KeyframeTrack: Time is not a valid number.",this,a,c),e=!1;break}if(o!==null&&o>c){Le("KeyframeTrack: Out of order keys.",this,a,c,o),e=!1;break}o=c}if(r!==void 0&&MN(r))for(let a=0,c=r.length;a!==c;++a){let l=r[a];if(isNaN(l)){Le("KeyframeTrack: Value is not a valid number.",this,a,l),e=!1;break}}return e}optimize(){let e=this.times.slice(),t=this.values.slice(),i=this.getValueSize(),r=this.getInterpolation()===Vd,s=e.length-1,o=1;for(let a=1;a<s;++a){let c=!1,l=e[a],u=e[a+1];if(l!==u&&(a!==1||l!==e[0]))if(r)c=!0;else{let f=a*i,d=f-i,h=f+i;for(let g=0;g!==i;++g){let x=t[f+g];if(x!==t[d+g]||x!==t[h+g]){c=!0;break}}}if(c){if(a!==o){e[o]=e[a];let f=a*i,d=o*i;for(let h=0;h!==i;++h)t[d+h]=t[f+h]}++o}}if(s>0){e[o]=e[s];for(let a=s*i,c=o*i,l=0;l!==i;++l)t[c+l]=t[a+l];++o}return o!==e.length?(this.times=e.slice(0,o),this.values=t.slice(0,o*i)):(this.times=e,this.values=t),this}clone(){let e=this.times.slice(),t=this.values.slice(),i=this.constructor,r=new i(this.name,e,t);return r.createInterpolant=this.createInterpolant,r}};Yn.prototype.ValueTypeName="";Yn.prototype.TimeBufferType=Float32Array;Yn.prototype.ValueBufferType=Float32Array;Yn.prototype.DefaultInterpolation=Kd;var Qr=class extends Yn{constructor(e,t,i){super(e,t,i)}};Qr.prototype.ValueTypeName="bool";Qr.prototype.ValueBufferType=Array;Qr.prototype.DefaultInterpolation=Ac;Qr.prototype.InterpolantFactoryMethodLinear=void 0;Qr.prototype.InterpolantFactoryMethodSmooth=void 0;var pf=class extends Yn{constructor(e,t,i,r){super(e,t,i,r)}};pf.prototype.ValueTypeName="color";var mf=class extends Yn{constructor(e,t,i,r){super(e,t,i,r)}};mf.prototype.ValueTypeName="number";var gf=class extends Kr{constructor(e,t,i,r){super(e,t,i,r)}interpolate_(e,t,i,r){let s=this.resultBuffer,o=this.sampleValues,a=this.valueSize,c=(i-t)/(r-t),l=e*a;for(let u=l+a;l!==u;l+=4)zi.slerpFlat(s,0,o,l-a,o,l,c);return s}},Gc=class extends Yn{constructor(e,t,i,r){super(e,t,i,r)}InterpolantFactoryMethodLinear(e){return new gf(this.times,this.values,this.getValueSize(),e)}};Gc.prototype.ValueTypeName="quaternion";Gc.prototype.InterpolantFactoryMethodSmooth=void 0;var es=class extends Yn{constructor(e,t,i){super(e,t,i)}};es.prototype.ValueTypeName="string";es.prototype.ValueBufferType=Array;es.prototype.DefaultInterpolation=Ac;es.prototype.InterpolantFactoryMethodLinear=void 0;es.prototype.InterpolantFactoryMethodSmooth=void 0;var vf=class extends Yn{constructor(e,t,i,r){super(e,t,i,r)}};vf.prototype.ValueTypeName="vector";var da=class extends bi{constructor(e,t=1){super(),this.isLight=!0,this.type="Light",this.color=new ct(e),this.intensity=t}dispose(){this.dispatchEvent({type:"dispose"})}copy(e,t){return super.copy(e,t),this.color.copy(e.color),this.intensity=e.intensity,this}toJSON(e){let t=super.toJSON(e);return t.object.color=this.color.getHex(),t.object.intensity=this.intensity,t}};var Iv=new Lt,fS=new k,hS=new k,yf=class{constructor(e){this.camera=e,this.intensity=1,this.bias=0,this.biasNode=null,this.normalBias=0,this.radius=1,this.blurSamples=8,this.mapSize=new gt(512,512),this.mapType=kn,this.map=null,this.mapPass=null,this.matrix=new Lt,this.autoUpdate=!0,this.needsUpdate=!1,this._frustum=new aa,this._frameExtents=new gt(1,1),this._viewportCount=1,this._viewports=[new kt(0,0,1,1)]}getViewportCount(){return this._viewportCount}getFrustum(){return this._frustum}updateMatrices(e){let t=this.camera,i=this.matrix;fS.setFromMatrixPosition(e.matrixWorld),t.position.copy(fS),hS.setFromMatrixPosition(e.target.matrixWorld),t.lookAt(hS),t.updateMatrixWorld(),Iv.multiplyMatrices(t.projectionMatrix,t.matrixWorldInverse),this._frustum.setFromProjectionMatrix(Iv,t.coordinateSystem,t.reversedDepth),t.coordinateSystem===na||t.reversedDepth?i.set(.5,0,0,.5,0,.5,0,.5,0,0,1,0,0,0,0,1):i.set(.5,0,0,.5,0,.5,0,.5,0,0,.5,.5,0,0,0,1),i.multiply(Iv)}getViewport(e){return this._viewports[e]}getFrameExtents(){return this._frameExtents}dispose(){this.map&&this.map.dispose(),this.mapPass&&this.mapPass.dispose()}copy(e){return this.camera=e.camera.clone(),this.intensity=e.intensity,this.bias=e.bias,this.radius=e.radius,this.autoUpdate=e.autoUpdate,this.needsUpdate=e.needsUpdate,this.normalBias=e.normalBias,this.blurSamples=e.blurSamples,this.mapSize.copy(e.mapSize),this.biasNode=e.biasNode,this}clone(){return new this.constructor().copy(this)}toJSON(){let e={};return this.intensity!==1&&(e.intensity=this.intensity),this.bias!==0&&(e.bias=this.bias),this.normalBias!==0&&(e.normalBias=this.normalBias),this.radius!==1&&(e.radius=this.radius),(this.mapSize.x!==512||this.mapSize.y!==512)&&(e.mapSize=this.mapSize.toArray()),e.camera=this.camera.toJSON(!1).object,delete e.camera.matrix,e}},Ud=new k,Bd=new zi,ki=new k,jc=class extends bi{constructor(){super(),this.isCamera=!0,this.type="Camera",this.matrixWorldInverse=new Lt,this.projectionMatrix=new Lt,this.projectionMatrixInverse=new Lt,this.coordinateSystem=Mi,this._reversedDepth=!1}get reversedDepth(){return this._reversedDepth}copy(e,t){return super.copy(e,t),this.matrixWorldInverse.copy(e.matrixWorldInverse),this.projectionMatrix.copy(e.projectionMatrix),this.projectionMatrixInverse.copy(e.projectionMatrixInverse),this.coordinateSystem=e.coordinateSystem,this}getWorldDirection(e){return super.getWorldDirection(e).negate()}updateMatrixWorld(e){super.updateMatrixWorld(e),this.matrixWorld.decompose(Ud,Bd,ki),ki.x===1&&ki.y===1&&ki.z===1?this.matrixWorldInverse.copy(this.matrixWorld).invert():this.matrixWorldInverse.compose(Ud,Bd,ki.set(1,1,1)).invert()}updateWorldMatrix(e,t){super.updateWorldMatrix(e,t),this.matrixWorld.decompose(Ud,Bd,ki),ki.x===1&&ki.y===1&&ki.z===1?this.matrixWorldInverse.copy(this.matrixWorld).invert():this.matrixWorldInverse.compose(Ud,Bd,ki.set(1,1,1)).invert()}clone(){return new this.constructor().copy(this)}},$r=new k,pS=new gt,mS=new gt,hn=class extends jc{constructor(e=50,t=1,i=.1,r=2e3){super(),this.isPerspectiveCamera=!0,this.type="PerspectiveCamera",this.fov=e,this.zoom=1,this.near=i,this.far=r,this.focus=10,this.aspect=t,this.view=null,this.filmGauge=35,this.filmOffset=0,this.updateProjectionMatrix()}copy(e,t){return super.copy(e,t),this.fov=e.fov,this.zoom=e.zoom,this.near=e.near,this.far=e.far,this.focus=e.focus,this.aspect=e.aspect,this.view=e.view===null?null:Object.assign({},e.view),this.filmGauge=e.filmGauge,this.filmOffset=e.filmOffset,this}setFocalLength(e){let t=.5*this.getFilmHeight()/e;this.fov=ef*2*Math.atan(t),this.updateProjectionMatrix()}getFocalLength(){let e=Math.tan(av*.5*this.fov);return .5*this.getFilmHeight()/e}getEffectiveFOV(){return ef*2*Math.atan(Math.tan(av*.5*this.fov)/this.zoom)}getFilmWidth(){return this.filmGauge*Math.min(this.aspect,1)}getFilmHeight(){return this.filmGauge/Math.max(this.aspect,1)}getViewBounds(e,t,i){$r.set(-1,-1,.5).applyMatrix4(this.projectionMatrixInverse),t.set($r.x,$r.y).multiplyScalar(-e/$r.z),$r.set(1,1,.5).applyMatrix4(this.projectionMatrixInverse),i.set($r.x,$r.y).multiplyScalar(-e/$r.z)}getViewSize(e,t){return this.getViewBounds(e,pS,mS),t.subVectors(mS,pS)}setViewOffset(e,t,i,r,s,o){this.aspect=e/t,this.view===null&&(this.view={enabled:!0,fullWidth:1,fullHeight:1,offsetX:0,offsetY:0,width:1,height:1}),this.view.enabled=!0,this.view.fullWidth=e,this.view.fullHeight=t,this.view.offsetX=i,this.view.offsetY=r,this.view.width=s,this.view.height=o,this.updateProjectionMatrix()}clearViewOffset(){this.view!==null&&(this.view.enabled=!1),this.updateProjectionMatrix()}updateProjectionMatrix(){let e=this.near,t=e*Math.tan(av*.5*this.fov)/this.zoom,i=2*t,r=this.aspect*i,s=-.5*r,o=this.view;if(this.view!==null&&this.view.enabled){let c=o.fullWidth,l=o.fullHeight;s+=o.offsetX*r/c,t-=o.offsetY*i/l,r*=o.width/c,i*=o.height/l}let a=this.filmOffset;a!==0&&(s+=e*a/this.getFilmWidth()),this.projectionMatrix.makePerspective(s,s+r,t,t-i,e,this.far,this.coordinateSystem,this.reversedDepth),this.projectionMatrixInverse.copy(this.projectionMatrix).invert()}toJSON(e){let t=super.toJSON(e);return t.object.fov=this.fov,t.object.zoom=this.zoom,t.object.near=this.near,t.object.far=this.far,t.object.focus=this.focus,t.object.aspect=this.aspect,this.view!==null&&(t.object.view=Object.assign({},this.view)),t.object.filmGauge=this.filmGauge,t.object.filmOffset=this.filmOffset,t}};var Bv=class extends yf{constructor(){super(new hn(90,1,.5,500)),this.isPointLightShadow=!0}},fa=class extends da{constructor(e,t,i=0,r=2){super(e,t),this.isPointLight=!0,this.type="PointLight",this.distance=i,this.decay=r,this.shadow=new Bv}get power(){return this.intensity*4*Math.PI}set power(e){this.intensity=e/(4*Math.PI)}dispose(){super.dispose(),this.shadow.dispose()}copy(e,t){return super.copy(e,t),this.distance=e.distance,this.decay=e.decay,this.shadow=e.shadow.clone(),this}toJSON(e){let t=super.toJSON(e);return t.object.distance=this.distance,t.object.decay=this.decay,t.object.shadow=this.shadow.toJSON(),t}},ha=class extends jc{constructor(e=-1,t=1,i=1,r=-1,s=.1,o=2e3){super(),this.isOrthographicCamera=!0,this.type="OrthographicCamera",this.zoom=1,this.view=null,this.left=e,this.right=t,this.top=i,this.bottom=r,this.near=s,this.far=o,this.updateProjectionMatrix()}copy(e,t){return super.copy(e,t),this.left=e.left,this.right=e.right,this.top=e.top,this.bottom=e.bottom,this.near=e.near,this.far=e.far,this.zoom=e.zoom,this.view=e.view===null?null:Object.assign({},e.view),this}setViewOffset(e,t,i,r,s,o){this.view===null&&(this.view={enabled:!0,fullWidth:1,fullHeight:1,offsetX:0,offsetY:0,width:1,height:1}),this.view.enabled=!0,this.view.fullWidth=e,this.view.fullHeight=t,this.view.offsetX=i,this.view.offsetY=r,this.view.width=s,this.view.height=o,this.updateProjectionMatrix()}clearViewOffset(){this.view!==null&&(this.view.enabled=!1),this.updateProjectionMatrix()}updateProjectionMatrix(){let e=(this.right-this.left)/(2*this.zoom),t=(this.top-this.bottom)/(2*this.zoom),i=(this.right+this.left)/2,r=(this.top+this.bottom)/2,s=i-e,o=i+e,a=r+t,c=r-t;if(this.view!==null&&this.view.enabled){let l=(this.right-this.left)/this.view.fullWidth/this.zoom,u=(this.top-this.bottom)/this.view.fullHeight/this.zoom;s+=l*this.view.offsetX,o=s+l*this.view.width,a-=u*this.view.offsetY,c=a-u*this.view.height}this.projectionMatrix.makeOrthographic(s,o,a,c,this.near,this.far,this.coordinateSystem,this.reversedDepth),this.projectionMatrixInverse.copy(this.projectionMatrix).invert()}toJSON(e){let t=super.toJSON(e);return t.object.zoom=this.zoom,t.object.left=this.left,t.object.right=this.right,t.object.top=this.top,t.object.bottom=this.bottom,t.object.near=this.near,t.object.far=this.far,this.view!==null&&(t.object.view=Object.assign({},this.view)),t}},Vv=class extends yf{constructor(){super(new ha(-5,5,5,-5,.5,500)),this.isDirectionalLightShadow=!0}},Wc=class extends da{constructor(e,t){super(e,t),this.isDirectionalLight=!0,this.type="DirectionalLight",this.position.copy(bi.DEFAULT_UP),this.updateMatrix(),this.target=new bi,this.shadow=new Vv}dispose(){super.dispose(),this.shadow.dispose()}copy(e){return super.copy(e),this.target=e.target.clone(),this.shadow=e.shadow.clone(),this}toJSON(e){let t=super.toJSON(e);return t.object.shadow=this.shadow.toJSON(),t.object.target=this.target.uuid,t}},$c=class extends da{constructor(e,t){super(e,t),this.isAmbientLight=!0,this.type="AmbientLight"}};var Qo=-90,ea=1,_f=class extends bi{constructor(e,t,i){super(),this.type="CubeCamera",this.renderTarget=i,this.coordinateSystem=null,this.activeMipmapLevel=0;let r=new hn(Qo,ea,e,t);r.layers=this.layers,this.add(r);let s=new hn(Qo,ea,e,t);s.layers=this.layers,this.add(s);let o=new hn(Qo,ea,e,t);o.layers=this.layers,this.add(o);let a=new hn(Qo,ea,e,t);a.layers=this.layers,this.add(a);let c=new hn(Qo,ea,e,t);c.layers=this.layers,this.add(c);let l=new hn(Qo,ea,e,t);l.layers=this.layers,this.add(l)}updateCoordinateSystem(){let e=this.coordinateSystem,t=this.children.concat(),[i,r,s,o,a,c]=t;for(let l of t)this.remove(l);if(e===Mi)i.up.set(0,1,0),i.lookAt(1,0,0),r.up.set(0,1,0),r.lookAt(-1,0,0),s.up.set(0,0,-1),s.lookAt(0,1,0),o.up.set(0,0,1),o.lookAt(0,-1,0),a.up.set(0,1,0),a.lookAt(0,0,1),c.up.set(0,1,0),c.lookAt(0,0,-1);else if(e===na)i.up.set(0,-1,0),i.lookAt(-1,0,0),r.up.set(0,-1,0),r.lookAt(1,0,0),s.up.set(0,0,1),s.lookAt(0,1,0),o.up.set(0,0,-1),o.lookAt(0,-1,0),a.up.set(0,-1,0),a.lookAt(0,0,1),c.up.set(0,-1,0),c.lookAt(0,0,-1);else throw new Error("THREE.CubeCamera.updateCoordinateSystem(): Invalid coordinate system: "+e);for(let l of t)this.add(l),l.updateMatrixWorld()}update(e,t){this.parent===null&&this.updateMatrixWorld();let{renderTarget:i,activeMipmapLevel:r}=this;this.coordinateSystem!==e.coordinateSystem&&(this.coordinateSystem=e.coordinateSystem,this.updateCoordinateSystem());let[s,o,a,c,l,u]=this.children,f=e.getRenderTarget(),d=e.getActiveCubeFace(),h=e.getActiveMipmapLevel(),g=e.xr.enabled;e.xr.enabled=!1;let x=i.texture.generateMipmaps;i.texture.generateMipmaps=!1;let m=!1;e.isWebGLRenderer===!0?m=e.state.buffers.depth.getReversed():m=e.reversedDepthBuffer,e.setRenderTarget(i,0,r),m&&e.autoClear===!1&&e.clearDepth(),e.render(t,s),e.setRenderTarget(i,1,r),m&&e.autoClear===!1&&e.clearDepth(),e.render(t,o),e.setRenderTarget(i,2,r),m&&e.autoClear===!1&&e.clearDepth(),e.render(t,a),e.setRenderTarget(i,3,r),m&&e.autoClear===!1&&e.clearDepth(),e.render(t,c),e.setRenderTarget(i,4,r),m&&e.autoClear===!1&&e.clearDepth(),e.render(t,l),i.texture.generateMipmaps=x,e.setRenderTarget(i,5,r),m&&e.autoClear===!1&&e.clearDepth(),e.render(t,u),e.setRenderTarget(f,d,h),e.xr.enabled=g,i.texture.needsPMREMUpdate=!0}},xf=class extends hn{constructor(e=[]){super(),this.isArrayCamera=!0,this.isMultiViewCamera=!1,this.cameras=e}};var uy="\\[\\]\\.:\\/",jN=new RegExp("["+uy+"]","g"),dy="[^"+uy+"]",WN="[^"+uy.replace("\\.","")+"]",$N=/((?:WC+[\/:])*)/.source.replace("WC",dy),qN=/(WCOD+)?/.source.replace("WCOD",WN),XN=/(?:\.(WC+)(?:\[(.+)\])?)?/.source.replace("WC",dy),YN=/\.(WC+)(?:\[(.+)\])?/.source.replace("WC",dy),ZN=new RegExp("^"+$N+qN+XN+YN+"$"),JN=["material","materials","bones","map"],Hv=class{constructor(e,t,i){let r=i||Ht.parseTrackName(t);this._targetGroup=e,this._bindings=e.subscribe_(t,r)}getValue(e,t){this.bind();let i=this._targetGroup.nCachedObjects_,r=this._bindings[i];r!==void 0&&r.getValue(e,t)}setValue(e,t){let i=this._bindings;for(let r=this._targetGroup.nCachedObjects_,s=i.length;r!==s;++r)i[r].setValue(e,t)}bind(){let e=this._bindings;for(let t=this._targetGroup.nCachedObjects_,i=e.length;t!==i;++t)e[t].bind()}unbind(){let e=this._bindings;for(let t=this._targetGroup.nCachedObjects_,i=e.length;t!==i;++t)e[t].unbind()}},Ht=(()=>{class n{constructor(t,i,r){this.path=i,this.parsedPath=r||n.parseTrackName(i),this.node=n.findNode(t,this.parsedPath.nodeName),this.rootNode=t,this.getValue=this._getValue_unbound,this.setValue=this._setValue_unbound}static create(t,i,r){return t&&t.isAnimationObjectGroup?new n.Composite(t,i,r):new n(t,i,r)}static sanitizeNodeName(t){return t.replace(/\s/g,"_").replace(jN,"")}static parseTrackName(t){let i=ZN.exec(t);if(i===null)throw new Error("PropertyBinding: Cannot parse trackName: "+t);let r={nodeName:i[2],objectName:i[3],objectIndex:i[4],propertyName:i[5],propertyIndex:i[6]},s=r.nodeName&&r.nodeName.lastIndexOf(".");if(s!==void 0&&s!==-1){let o=r.nodeName.substring(s+1);JN.indexOf(o)!==-1&&(r.nodeName=r.nodeName.substring(0,s),r.objectName=o)}if(r.propertyName===null||r.propertyName.length===0)throw new Error("PropertyBinding: can not parse propertyName from trackName: "+t);return r}static findNode(t,i){if(i===void 0||i===""||i==="."||i===-1||i===t.name||i===t.uuid)return t;if(t.skeleton){let r=t.skeleton.getBoneByName(i);if(r!==void 0)return r}if(t.children){let r=function(o){for(let a=0;a<o.length;a++){let c=o[a];if(c.name===i||c.uuid===i)return c;let l=r(c.children);if(l)return l}return null},s=r(t.children);if(s)return s}return null}_getValue_unavailable(){}_setValue_unavailable(){}_getValue_direct(t,i){t[i]=this.targetObject[this.propertyName]}_getValue_array(t,i){let r=this.resolvedProperty;for(let s=0,o=r.length;s!==o;++s)t[i++]=r[s]}_getValue_arrayElement(t,i){t[i]=this.resolvedProperty[this.propertyIndex]}_getValue_toArray(t,i){this.resolvedProperty.toArray(t,i)}_setValue_direct(t,i){this.targetObject[this.propertyName]=t[i]}_setValue_direct_setNeedsUpdate(t,i){this.targetObject[this.propertyName]=t[i],this.targetObject.needsUpdate=!0}_setValue_direct_setMatrixWorldNeedsUpdate(t,i){this.targetObject[this.propertyName]=t[i],this.targetObject.matrixWorldNeedsUpdate=!0}_setValue_array(t,i){let r=this.resolvedProperty;for(let s=0,o=r.length;s!==o;++s)r[s]=t[i++]}_setValue_array_setNeedsUpdate(t,i){let r=this.resolvedProperty;for(let s=0,o=r.length;s!==o;++s)r[s]=t[i++];this.targetObject.needsUpdate=!0}_setValue_array_setMatrixWorldNeedsUpdate(t,i){let r=this.resolvedProperty;for(let s=0,o=r.length;s!==o;++s)r[s]=t[i++];this.targetObject.matrixWorldNeedsUpdate=!0}_setValue_arrayElement(t,i){this.resolvedProperty[this.propertyIndex]=t[i]}_setValue_arrayElement_setNeedsUpdate(t,i){this.resolvedProperty[this.propertyIndex]=t[i],this.targetObject.needsUpdate=!0}_setValue_arrayElement_setMatrixWorldNeedsUpdate(t,i){this.resolvedProperty[this.propertyIndex]=t[i],this.targetObject.matrixWorldNeedsUpdate=!0}_setValue_fromArray(t,i){this.resolvedProperty.fromArray(t,i)}_setValue_fromArray_setNeedsUpdate(t,i){this.resolvedProperty.fromArray(t,i),this.targetObject.needsUpdate=!0}_setValue_fromArray_setMatrixWorldNeedsUpdate(t,i){this.resolvedProperty.fromArray(t,i),this.targetObject.matrixWorldNeedsUpdate=!0}_getValue_unbound(t,i){this.bind(),this.getValue(t,i)}_setValue_unbound(t,i){this.bind(),this.setValue(t,i)}bind(){let t=this.node,i=this.parsedPath,r=i.objectName,s=i.propertyName,o=i.propertyIndex;if(t||(t=n.findNode(this.rootNode,i.nodeName),this.node=t),this.getValue=this._getValue_unavailable,this.setValue=this._setValue_unavailable,!t){Oe("PropertyBinding: No target node found for track: "+this.path+".");return}if(r){let u=i.objectIndex;switch(r){case"materials":if(!t.material){Le("PropertyBinding: Can not bind to material as node does not have a material.",this);return}if(!t.material.materials){Le("PropertyBinding: Can not bind to material.materials as node.material does not have a materials array.",this);return}t=t.material.materials;break;case"bones":if(!t.skeleton){Le("PropertyBinding: Can not bind to bones as node does not have a skeleton.",this);return}t=t.skeleton.bones;for(let f=0;f<t.length;f++)if(t[f].name===u){u=f;break}break;case"map":if("map"in t){t=t.map;break}if(!t.material){Le("PropertyBinding: Can not bind to material as node does not have a material.",this);return}if(!t.material.map){Le("PropertyBinding: Can not bind to material.map as node.material does not have a map.",this);return}t=t.material.map;break;default:if(t[r]===void 0){Le("PropertyBinding: Can not bind to objectName of node undefined.",this);return}t=t[r]}if(u!==void 0){if(t[u]===void 0){Le("PropertyBinding: Trying to bind to objectIndex of objectName, but is undefined.",this,t);return}t=t[u]}}let a=t[s];if(a===void 0){let u=i.nodeName;Le("PropertyBinding: Trying to update property for track: "+u+"."+s+" but it wasn't found.",t);return}let c=this.Versioning.None;this.targetObject=t,t.isMaterial===!0?c=this.Versioning.NeedsUpdate:t.isObject3D===!0&&(c=this.Versioning.MatrixWorldNeedsUpdate);let l=this.BindingType.Direct;if(o!==void 0){if(s==="morphTargetInfluences"){if(!t.geometry){Le("PropertyBinding: Can not bind to morphTargetInfluences because node does not have a geometry.",this);return}if(!t.geometry.morphAttributes){Le("PropertyBinding: Can not bind to morphTargetInfluences because node does not have a geometry.morphAttributes.",this);return}t.morphTargetDictionary[o]!==void 0&&(o=t.morphTargetDictionary[o])}l=this.BindingType.ArrayElement,this.resolvedProperty=a,this.propertyIndex=o}else a.fromArray!==void 0&&a.toArray!==void 0?(l=this.BindingType.HasFromToArray,this.resolvedProperty=a):Array.isArray(a)?(l=this.BindingType.EntireArray,this.resolvedProperty=a):this.propertyName=s;this.getValue=this.GetterByBindingType[l],this.setValue=this.SetterByBindingTypeAndVersioning[l][c]}unbind(){this.node=null,this.getValue=this._getValue_unbound,this.setValue=this._setValue_unbound}}return n.Composite=Hv,n})();Ht.prototype.BindingType={Direct:0,EntireArray:1,ArrayElement:2,HasFromToArray:3};Ht.prototype.Versioning={None:0,NeedsUpdate:1,MatrixWorldNeedsUpdate:2};Ht.prototype.GetterByBindingType=[Ht.prototype._getValue_direct,Ht.prototype._getValue_array,Ht.prototype._getValue_arrayElement,Ht.prototype._getValue_toArray];Ht.prototype.SetterByBindingTypeAndVersioning=[[Ht.prototype._setValue_direct,Ht.prototype._setValue_direct_setNeedsUpdate,Ht.prototype._setValue_direct_setMatrixWorldNeedsUpdate],[Ht.prototype._setValue_array,Ht.prototype._setValue_array_setNeedsUpdate,Ht.prototype._setValue_array_setMatrixWorldNeedsUpdate],[Ht.prototype._setValue_arrayElement,Ht.prototype._setValue_arrayElement_setNeedsUpdate,Ht.prototype._setValue_arrayElement_setMatrixWorldNeedsUpdate],[Ht.prototype._setValue_fromArray,Ht.prototype._setValue_fromArray_setNeedsUpdate,Ht.prototype._setValue_fromArray_setMatrixWorldNeedsUpdate]];var w8=new Float32Array(1);var zv=class n{static{n.prototype.isMatrix2=!0}constructor(e,t,i,r){this.elements=[1,0,0,1],e!==void 0&&this.set(e,t,i,r)}identity(){return this.set(1,0,0,1),this}fromArray(e,t=0){for(let i=0;i<4;i++)this.elements[i]=e[i+t];return this}set(e,t,i,r){let s=this.elements;return s[0]=e,s[2]=t,s[1]=i,s[3]=r,this}};function fy(n,e,t,i){let r=KN(i);switch(t){case ry:return n*e;case oy:return n*e/r.components*r.byteLength;case Df:return n*e/r.components*r.byteLength;case rs:return n*e*2/r.components*r.byteLength;case Af:return n*e*2/r.components*r.byteLength;case sy:return n*e*3/r.components*r.byteLength;case si:return n*e*4/r.components*r.byteLength;case If:return n*e*4/r.components*r.byteLength;case Jc:case Kc:return Math.floor((n+3)/4)*Math.floor((e+3)/4)*8;case Qc:case el:return Math.floor((n+3)/4)*Math.floor((e+3)/4)*16;case Nf:case Of:return Math.max(n,16)*Math.max(e,8)/4;case Rf:case Pf:return Math.max(n,8)*Math.max(e,8)/2;case Ff:case Lf:case Uf:case Bf:return Math.floor((n+3)/4)*Math.floor((e+3)/4)*8;case kf:case tl:case Vf:return Math.floor((n+3)/4)*Math.floor((e+3)/4)*16;case Hf:return Math.floor((n+3)/4)*Math.floor((e+3)/4)*16;case zf:return Math.floor((n+4)/5)*Math.floor((e+3)/4)*16;case Gf:return Math.floor((n+4)/5)*Math.floor((e+4)/5)*16;case jf:return Math.floor((n+5)/6)*Math.floor((e+4)/5)*16;case Wf:return Math.floor((n+5)/6)*Math.floor((e+5)/6)*16;case $f:return Math.floor((n+7)/8)*Math.floor((e+4)/5)*16;case qf:return Math.floor((n+7)/8)*Math.floor((e+5)/6)*16;case Xf:return Math.floor((n+7)/8)*Math.floor((e+7)/8)*16;case Yf:return Math.floor((n+9)/10)*Math.floor((e+4)/5)*16;case Zf:return Math.floor((n+9)/10)*Math.floor((e+5)/6)*16;case Jf:return Math.floor((n+9)/10)*Math.floor((e+7)/8)*16;case Kf:return Math.floor((n+9)/10)*Math.floor((e+9)/10)*16;case Qf:return Math.floor((n+11)/12)*Math.floor((e+9)/10)*16;case eh:return Math.floor((n+11)/12)*Math.floor((e+11)/12)*16;case th:case nh:case ih:return Math.ceil(n/4)*Math.ceil(e/4)*16;case rh:case sh:return Math.ceil(n/4)*Math.ceil(e/4)*8;case nl:case oh:return Math.ceil(n/4)*Math.ceil(e/4)*16}throw new Error(`Unable to determine texture byte length for ${t} format.`)}function KN(n){switch(n){case kn:case ey:return{byteLength:1,components:1};case ma:case ty:case Wi:return{byteLength:2,components:1};case Cf:case Tf:return{byteLength:2,components:4};case Ei:case wf:case wi:return{byteLength:4,components:1};case ny:case iy:return{byteLength:4,components:3}}throw new Error(`Unknown texture type ${n}.`)}typeof __THREE_DEVTOOLS__<"u"&&__THREE_DEVTOOLS__.dispatchEvent(new CustomEvent("register",{detail:{revision:Mf}}));typeof window<"u"&&(window.__THREE__?Oe("WARNING: Multiple instances of Three.js being imported."):window.__THREE__=Mf);function bE(){let n=null,e=!1,t=null,i=null;function r(s,o){t(s,o),i=n.requestAnimationFrame(r)}return{start:function(){e!==!0&&t!==null&&n!==null&&(i=n.requestAnimationFrame(r),e=!0)},stop:function(){n!==null&&n.cancelAnimationFrame(i),e=!1},setAnimationLoop:function(s){t=s},setContext:function(s){n=s}}}function QN(n){let e=new WeakMap;function t(a,c){let l=a.array,u=a.usage,f=l.byteLength,d=n.createBuffer();n.bindBuffer(c,d),n.bufferData(c,l,u),a.onUploadCallback();let h;if(l instanceof Float32Array)h=n.FLOAT;else if(typeof Float16Array<"u"&&l instanceof Float16Array)h=n.HALF_FLOAT;else if(l instanceof Uint16Array)a.isFloat16BufferAttribute?h=n.HALF_FLOAT:h=n.UNSIGNED_SHORT;else if(l instanceof Int16Array)h=n.SHORT;else if(l instanceof Uint32Array)h=n.UNSIGNED_INT;else if(l instanceof Int32Array)h=n.INT;else if(l instanceof Int8Array)h=n.BYTE;else if(l instanceof Uint8Array)h=n.UNSIGNED_BYTE;else if(l instanceof Uint8ClampedArray)h=n.UNSIGNED_BYTE;else throw new Error("THREE.WebGLAttributes: Unsupported buffer data format: "+l);return{buffer:d,type:h,bytesPerElement:l.BYTES_PER_ELEMENT,version:a.version,size:f}}function i(a,c,l){let u=c.array,f=c.updateRanges;if(n.bindBuffer(l,a),f.length===0)n.bufferSubData(l,0,u);else{f.sort((h,g)=>h.start-g.start);let d=0;for(let h=1;h<f.length;h++){let g=f[d],x=f[h];x.start<=g.start+g.count+1?g.count=Math.max(g.count,x.start+x.count-g.start):(++d,f[d]=x)}f.length=d+1;for(let h=0,g=f.length;h<g;h++){let x=f[h];n.bufferSubData(l,x.start*u.BYTES_PER_ELEMENT,u,x.start,x.count)}c.clearUpdateRanges()}c.onUploadCallback()}function r(a){return a.isInterleavedBufferAttribute&&(a=a.data),e.get(a)}function s(a){a.isInterleavedBufferAttribute&&(a=a.data);let c=e.get(a);c&&(n.deleteBuffer(c.buffer),e.delete(a))}function o(a,c){if(a.isInterleavedBufferAttribute&&(a=a.data),a.isGLBufferAttribute){let u=e.get(a);(!u||u.version<a.version)&&e.set(a,{buffer:a.buffer,type:a.type,bytesPerElement:a.elementSize,version:a.version});return}let l=e.get(a);if(l===void 0)e.set(a,t(a,c));else if(l.version<a.version){if(l.size!==a.array.byteLength)throw new Error("THREE.WebGLAttributes: The size of the buffer attribute's array buffer does not match the original size. Resizing buffer attributes is not supported.");i(l.buffer,a,c),l.version=a.version}}return{get:r,remove:s,update:o}}var eP=`#ifdef USE_ALPHAHASH
	if ( diffuseColor.a < getAlphaHashThreshold( vPosition ) ) discard;
#endif`,tP=`#ifdef USE_ALPHAHASH
	const float ALPHA_HASH_SCALE = 0.05;
	float hash2D( vec2 value ) {
		return fract( 1.0e4 * sin( 17.0 * value.x + 0.1 * value.y ) * ( 0.1 + abs( sin( 13.0 * value.y + value.x ) ) ) );
	}
	float hash3D( vec3 value ) {
		return hash2D( vec2( hash2D( value.xy ), value.z ) );
	}
	float getAlphaHashThreshold( vec3 position ) {
		float maxDeriv = max(
			length( dFdx( position.xyz ) ),
			length( dFdy( position.xyz ) )
		);
		float pixScale = 1.0 / ( ALPHA_HASH_SCALE * maxDeriv );
		vec2 pixScales = vec2(
			exp2( floor( log2( pixScale ) ) ),
			exp2( ceil( log2( pixScale ) ) )
		);
		vec2 alpha = vec2(
			hash3D( floor( pixScales.x * position.xyz ) ),
			hash3D( floor( pixScales.y * position.xyz ) )
		);
		float lerpFactor = fract( log2( pixScale ) );
		float x = ( 1.0 - lerpFactor ) * alpha.x + lerpFactor * alpha.y;
		float a = min( lerpFactor, 1.0 - lerpFactor );
		vec3 cases = vec3(
			x * x / ( 2.0 * a * ( 1.0 - a ) ),
			( x - 0.5 * a ) / ( 1.0 - a ),
			1.0 - ( ( 1.0 - x ) * ( 1.0 - x ) / ( 2.0 * a * ( 1.0 - a ) ) )
		);
		float threshold = ( x < ( 1.0 - a ) )
			? ( ( x < a ) ? cases.x : cases.y )
			: cases.z;
		return clamp( threshold , 1.0e-6, 1.0 );
	}
#endif`,nP=`#ifdef USE_ALPHAMAP
	diffuseColor.a *= texture2D( alphaMap, vAlphaMapUv ).g;
#endif`,iP=`#ifdef USE_ALPHAMAP
	uniform sampler2D alphaMap;
#endif`,rP=`#ifdef USE_ALPHATEST
	#ifdef ALPHA_TO_COVERAGE
	diffuseColor.a = smoothstep( alphaTest, alphaTest + fwidth( diffuseColor.a ), diffuseColor.a );
	if ( diffuseColor.a == 0.0 ) discard;
	#else
	if ( diffuseColor.a < alphaTest ) discard;
	#endif
#endif`,sP=`#ifdef USE_ALPHATEST
	uniform float alphaTest;
#endif`,oP=`#ifdef USE_AOMAP
	float ambientOcclusion = ( texture2D( aoMap, vAoMapUv ).r - 1.0 ) * aoMapIntensity + 1.0;
	reflectedLight.indirectDiffuse *= ambientOcclusion;
	#if defined( USE_CLEARCOAT ) 
		clearcoatSpecularIndirect *= ambientOcclusion;
	#endif
	#if defined( USE_SHEEN ) 
		sheenSpecularIndirect *= ambientOcclusion;
	#endif
	#if defined( USE_ENVMAP ) && defined( STANDARD )
		float dotNV = saturate( dot( geometryNormal, geometryViewDir ) );
		reflectedLight.indirectSpecular *= computeSpecularOcclusion( dotNV, ambientOcclusion, material.roughness );
	#endif
#endif`,aP=`#ifdef USE_AOMAP
	uniform sampler2D aoMap;
	uniform float aoMapIntensity;
#endif`,cP=`#ifdef USE_BATCHING
	#if ! defined( GL_ANGLE_multi_draw )
	#define gl_DrawID _gl_DrawID
	uniform int _gl_DrawID;
	#endif
	uniform highp sampler2D batchingTexture;
	uniform highp usampler2D batchingIdTexture;
	mat4 getBatchingMatrix( const in float i ) {
		int size = textureSize( batchingTexture, 0 ).x;
		int j = int( i ) * 4;
		int x = j % size;
		int y = j / size;
		vec4 v1 = texelFetch( batchingTexture, ivec2( x, y ), 0 );
		vec4 v2 = texelFetch( batchingTexture, ivec2( x + 1, y ), 0 );
		vec4 v3 = texelFetch( batchingTexture, ivec2( x + 2, y ), 0 );
		vec4 v4 = texelFetch( batchingTexture, ivec2( x + 3, y ), 0 );
		return mat4( v1, v2, v3, v4 );
	}
	float getIndirectIndex( const in int i ) {
		int size = textureSize( batchingIdTexture, 0 ).x;
		int x = i % size;
		int y = i / size;
		return float( texelFetch( batchingIdTexture, ivec2( x, y ), 0 ).r );
	}
#endif
#ifdef USE_BATCHING_COLOR
	uniform sampler2D batchingColorTexture;
	vec4 getBatchingColor( const in float i ) {
		int size = textureSize( batchingColorTexture, 0 ).x;
		int j = int( i );
		int x = j % size;
		int y = j / size;
		return texelFetch( batchingColorTexture, ivec2( x, y ), 0 );
	}
#endif`,lP=`#ifdef USE_BATCHING
	mat4 batchingMatrix = getBatchingMatrix( getIndirectIndex( gl_DrawID ) );
#endif`,uP=`vec3 transformed = vec3( position );
#ifdef USE_ALPHAHASH
	vPosition = vec3( position );
#endif`,dP=`vec3 objectNormal = vec3( normal );
#ifdef USE_TANGENT
	vec3 objectTangent = vec3( tangent.xyz );
#endif`,fP=`float G_BlinnPhong_Implicit( ) {
	return 0.25;
}
float D_BlinnPhong( const in float shininess, const in float dotNH ) {
	return RECIPROCAL_PI * ( shininess * 0.5 + 1.0 ) * pow( dotNH, shininess );
}
vec3 BRDF_BlinnPhong( const in vec3 lightDir, const in vec3 viewDir, const in vec3 normal, const in vec3 specularColor, const in float shininess ) {
	vec3 halfDir = normalize( lightDir + viewDir );
	float dotNH = saturate( dot( normal, halfDir ) );
	float dotVH = saturate( dot( viewDir, halfDir ) );
	vec3 F = F_Schlick( specularColor, 1.0, dotVH );
	float G = G_BlinnPhong_Implicit( );
	float D = D_BlinnPhong( shininess, dotNH );
	return F * ( G * D );
} // validated`,hP=`#ifdef USE_IRIDESCENCE
	const mat3 XYZ_TO_REC709 = mat3(
		 3.2404542, -0.9692660,  0.0556434,
		-1.5371385,  1.8760108, -0.2040259,
		-0.4985314,  0.0415560,  1.0572252
	);
	vec3 Fresnel0ToIor( vec3 fresnel0 ) {
		vec3 sqrtF0 = sqrt( fresnel0 );
		return ( vec3( 1.0 ) + sqrtF0 ) / ( vec3( 1.0 ) - sqrtF0 );
	}
	vec3 IorToFresnel0( vec3 transmittedIor, float incidentIor ) {
		return pow2( ( transmittedIor - vec3( incidentIor ) ) / ( transmittedIor + vec3( incidentIor ) ) );
	}
	float IorToFresnel0( float transmittedIor, float incidentIor ) {
		return pow2( ( transmittedIor - incidentIor ) / ( transmittedIor + incidentIor ));
	}
	vec3 evalSensitivity( float OPD, vec3 shift ) {
		float phase = 2.0 * PI * OPD * 1.0e-9;
		vec3 val = vec3( 5.4856e-13, 4.4201e-13, 5.2481e-13 );
		vec3 pos = vec3( 1.6810e+06, 1.7953e+06, 2.2084e+06 );
		vec3 var = vec3( 4.3278e+09, 9.3046e+09, 6.6121e+09 );
		vec3 xyz = val * sqrt( 2.0 * PI * var ) * cos( pos * phase + shift ) * exp( - pow2( phase ) * var );
		xyz.x += 9.7470e-14 * sqrt( 2.0 * PI * 4.5282e+09 ) * cos( 2.2399e+06 * phase + shift[ 0 ] ) * exp( - 4.5282e+09 * pow2( phase ) );
		xyz /= 1.0685e-7;
		vec3 rgb = XYZ_TO_REC709 * xyz;
		return rgb;
	}
	vec3 evalIridescence( float outsideIOR, float eta2, float cosTheta1, float thinFilmThickness, vec3 baseF0 ) {
		vec3 I;
		float iridescenceIOR = mix( outsideIOR, eta2, smoothstep( 0.0, 0.03, thinFilmThickness ) );
		float sinTheta2Sq = pow2( outsideIOR / iridescenceIOR ) * ( 1.0 - pow2( cosTheta1 ) );
		float cosTheta2Sq = 1.0 - sinTheta2Sq;
		if ( cosTheta2Sq < 0.0 ) {
			return vec3( 1.0 );
		}
		float cosTheta2 = sqrt( cosTheta2Sq );
		float R0 = IorToFresnel0( iridescenceIOR, outsideIOR );
		float R12 = F_Schlick( R0, 1.0, cosTheta1 );
		float T121 = 1.0 - R12;
		float phi12 = 0.0;
		if ( iridescenceIOR < outsideIOR ) phi12 = PI;
		float phi21 = PI - phi12;
		vec3 baseIOR = Fresnel0ToIor( clamp( baseF0, 0.0, 0.9999 ) );		vec3 R1 = IorToFresnel0( baseIOR, iridescenceIOR );
		vec3 R23 = F_Schlick( R1, 1.0, cosTheta2 );
		vec3 phi23 = vec3( 0.0 );
		if ( baseIOR[ 0 ] < iridescenceIOR ) phi23[ 0 ] = PI;
		if ( baseIOR[ 1 ] < iridescenceIOR ) phi23[ 1 ] = PI;
		if ( baseIOR[ 2 ] < iridescenceIOR ) phi23[ 2 ] = PI;
		float OPD = 2.0 * iridescenceIOR * thinFilmThickness * cosTheta2;
		vec3 phi = vec3( phi21 ) + phi23;
		vec3 R123 = clamp( R12 * R23, 1e-5, 0.9999 );
		vec3 r123 = sqrt( R123 );
		vec3 Rs = pow2( T121 ) * R23 / ( vec3( 1.0 ) - R123 );
		vec3 C0 = R12 + Rs;
		I = C0;
		vec3 Cm = Rs - T121;
		for ( int m = 1; m <= 2; ++ m ) {
			Cm *= r123;
			vec3 Sm = 2.0 * evalSensitivity( float( m ) * OPD, float( m ) * phi );
			I += Cm * Sm;
		}
		return max( I, vec3( 0.0 ) );
	}
#endif`,pP=`#ifdef USE_BUMPMAP
	uniform sampler2D bumpMap;
	uniform float bumpScale;
	vec2 dHdxy_fwd() {
		vec2 dSTdx = dFdx( vBumpMapUv );
		vec2 dSTdy = dFdy( vBumpMapUv );
		float Hll = bumpScale * texture2D( bumpMap, vBumpMapUv ).x;
		float dBx = bumpScale * texture2D( bumpMap, vBumpMapUv + dSTdx ).x - Hll;
		float dBy = bumpScale * texture2D( bumpMap, vBumpMapUv + dSTdy ).x - Hll;
		return vec2( dBx, dBy );
	}
	vec3 perturbNormalArb( vec3 surf_pos, vec3 surf_norm, vec2 dHdxy, float faceDirection ) {
		vec3 vSigmaX = normalize( dFdx( surf_pos.xyz ) );
		vec3 vSigmaY = normalize( dFdy( surf_pos.xyz ) );
		vec3 vN = surf_norm;
		vec3 R1 = cross( vSigmaY, vN );
		vec3 R2 = cross( vN, vSigmaX );
		float fDet = dot( vSigmaX, R1 ) * faceDirection;
		vec3 vGrad = sign( fDet ) * ( dHdxy.x * R1 + dHdxy.y * R2 );
		return normalize( abs( fDet ) * surf_norm - vGrad );
	}
#endif`,mP=`#if NUM_CLIPPING_PLANES > 0
	vec4 plane;
	#ifdef ALPHA_TO_COVERAGE
		float distanceToPlane, distanceGradient;
		float clipOpacity = 1.0;
		#pragma unroll_loop_start
		for ( int i = 0; i < UNION_CLIPPING_PLANES; i ++ ) {
			plane = clippingPlanes[ i ];
			distanceToPlane = - dot( vClipPosition, plane.xyz ) + plane.w;
			distanceGradient = fwidth( distanceToPlane ) / 2.0;
			clipOpacity *= smoothstep( - distanceGradient, distanceGradient, distanceToPlane );
			if ( clipOpacity == 0.0 ) discard;
		}
		#pragma unroll_loop_end
		#if UNION_CLIPPING_PLANES < NUM_CLIPPING_PLANES
			float unionClipOpacity = 1.0;
			#pragma unroll_loop_start
			for ( int i = UNION_CLIPPING_PLANES; i < NUM_CLIPPING_PLANES; i ++ ) {
				plane = clippingPlanes[ i ];
				distanceToPlane = - dot( vClipPosition, plane.xyz ) + plane.w;
				distanceGradient = fwidth( distanceToPlane ) / 2.0;
				unionClipOpacity *= 1.0 - smoothstep( - distanceGradient, distanceGradient, distanceToPlane );
			}
			#pragma unroll_loop_end
			clipOpacity *= 1.0 - unionClipOpacity;
		#endif
		diffuseColor.a *= clipOpacity;
		if ( diffuseColor.a == 0.0 ) discard;
	#else
		#pragma unroll_loop_start
		for ( int i = 0; i < UNION_CLIPPING_PLANES; i ++ ) {
			plane = clippingPlanes[ i ];
			if ( dot( vClipPosition, plane.xyz ) > plane.w ) discard;
		}
		#pragma unroll_loop_end
		#if UNION_CLIPPING_PLANES < NUM_CLIPPING_PLANES
			bool clipped = true;
			#pragma unroll_loop_start
			for ( int i = UNION_CLIPPING_PLANES; i < NUM_CLIPPING_PLANES; i ++ ) {
				plane = clippingPlanes[ i ];
				clipped = ( dot( vClipPosition, plane.xyz ) > plane.w ) && clipped;
			}
			#pragma unroll_loop_end
			if ( clipped ) discard;
		#endif
	#endif
#endif`,gP=`#if NUM_CLIPPING_PLANES > 0
	varying vec3 vClipPosition;
	uniform vec4 clippingPlanes[ NUM_CLIPPING_PLANES ];
#endif`,vP=`#if NUM_CLIPPING_PLANES > 0
	varying vec3 vClipPosition;
#endif`,yP=`#if NUM_CLIPPING_PLANES > 0
	vClipPosition = - mvPosition.xyz;
#endif`,_P=`#if defined( USE_COLOR ) || defined( USE_COLOR_ALPHA )
	diffuseColor *= vColor;
#endif`,xP=`#if defined( USE_COLOR ) || defined( USE_COLOR_ALPHA )
	varying vec4 vColor;
#endif`,MP=`#if defined( USE_COLOR ) || defined( USE_COLOR_ALPHA ) || defined( USE_INSTANCING_COLOR ) || defined( USE_BATCHING_COLOR )
	varying vec4 vColor;
#endif`,bP=`#if defined( USE_COLOR ) || defined( USE_COLOR_ALPHA ) || defined( USE_INSTANCING_COLOR ) || defined( USE_BATCHING_COLOR )
	vColor = vec4( 1.0 );
#endif
#ifdef USE_COLOR_ALPHA
	vColor *= color;
#elif defined( USE_COLOR )
	vColor.rgb *= color;
#endif
#ifdef USE_INSTANCING_COLOR
	vColor.rgb *= instanceColor.rgb;
#endif
#ifdef USE_BATCHING_COLOR
	vColor *= getBatchingColor( getIndirectIndex( gl_DrawID ) );
#endif`,SP=`#define PI 3.141592653589793
#define PI2 6.283185307179586
#define PI_HALF 1.5707963267948966
#define RECIPROCAL_PI 0.3183098861837907
#define RECIPROCAL_PI2 0.15915494309189535
#define EPSILON 1e-6
#ifndef saturate
#define saturate( a ) clamp( a, 0.0, 1.0 )
#endif
#define whiteComplement( a ) ( 1.0 - saturate( a ) )
float pow2( const in float x ) { return x*x; }
vec3 pow2( const in vec3 x ) { return x*x; }
float pow3( const in float x ) { return x*x*x; }
float pow4( const in float x ) { float x2 = x*x; return x2*x2; }
float max3( const in vec3 v ) { return max( max( v.x, v.y ), v.z ); }
float average( const in vec3 v ) { return dot( v, vec3( 0.3333333 ) ); }
highp float rand( const in vec2 uv ) {
	const highp float a = 12.9898, b = 78.233, c = 43758.5453;
	highp float dt = dot( uv.xy, vec2( a,b ) ), sn = mod( dt, PI );
	return fract( sin( sn ) * c );
}
#ifdef HIGH_PRECISION
	float precisionSafeLength( vec3 v ) { return length( v ); }
#else
	float precisionSafeLength( vec3 v ) {
		float maxComponent = max3( abs( v ) );
		return length( v / maxComponent ) * maxComponent;
	}
#endif
struct IncidentLight {
	vec3 color;
	vec3 direction;
	bool visible;
};
struct ReflectedLight {
	vec3 directDiffuse;
	vec3 directSpecular;
	vec3 indirectDiffuse;
	vec3 indirectSpecular;
};
#ifdef USE_ALPHAHASH
	varying vec3 vPosition;
#endif
vec3 transformDirection( in vec3 dir, in mat4 matrix ) {
	return normalize( ( matrix * vec4( dir, 0.0 ) ).xyz );
}
vec3 inverseTransformDirection( in vec3 dir, in mat4 matrix ) {
	return normalize( ( vec4( dir, 0.0 ) * matrix ).xyz );
}
bool isPerspectiveMatrix( mat4 m ) {
	return m[ 2 ][ 3 ] == - 1.0;
}
vec2 equirectUv( in vec3 dir ) {
	float u = atan( dir.z, dir.x ) * RECIPROCAL_PI2 + 0.5;
	float v = asin( clamp( dir.y, - 1.0, 1.0 ) ) * RECIPROCAL_PI + 0.5;
	return vec2( u, v );
}
vec3 BRDF_Lambert( const in vec3 diffuseColor ) {
	return RECIPROCAL_PI * diffuseColor;
}
vec3 F_Schlick( const in vec3 f0, const in float f90, const in float dotVH ) {
	float fresnel = exp2( ( - 5.55473 * dotVH - 6.98316 ) * dotVH );
	return f0 * ( 1.0 - fresnel ) + ( f90 * fresnel );
}
float F_Schlick( const in float f0, const in float f90, const in float dotVH ) {
	float fresnel = exp2( ( - 5.55473 * dotVH - 6.98316 ) * dotVH );
	return f0 * ( 1.0 - fresnel ) + ( f90 * fresnel );
} // validated`,EP=`#ifdef ENVMAP_TYPE_CUBE_UV
	#define cubeUV_minMipLevel 4.0
	#define cubeUV_minTileSize 16.0
	float getFace( vec3 direction ) {
		vec3 absDirection = abs( direction );
		float face = - 1.0;
		if ( absDirection.x > absDirection.z ) {
			if ( absDirection.x > absDirection.y )
				face = direction.x > 0.0 ? 0.0 : 3.0;
			else
				face = direction.y > 0.0 ? 1.0 : 4.0;
		} else {
			if ( absDirection.z > absDirection.y )
				face = direction.z > 0.0 ? 2.0 : 5.0;
			else
				face = direction.y > 0.0 ? 1.0 : 4.0;
		}
		return face;
	}
	vec2 getUV( vec3 direction, float face ) {
		vec2 uv;
		if ( face == 0.0 ) {
			uv = vec2( direction.z, direction.y ) / abs( direction.x );
		} else if ( face == 1.0 ) {
			uv = vec2( - direction.x, - direction.z ) / abs( direction.y );
		} else if ( face == 2.0 ) {
			uv = vec2( - direction.x, direction.y ) / abs( direction.z );
		} else if ( face == 3.0 ) {
			uv = vec2( - direction.z, direction.y ) / abs( direction.x );
		} else if ( face == 4.0 ) {
			uv = vec2( - direction.x, direction.z ) / abs( direction.y );
		} else {
			uv = vec2( direction.x, direction.y ) / abs( direction.z );
		}
		return 0.5 * ( uv + 1.0 );
	}
	vec3 bilinearCubeUV( sampler2D envMap, vec3 direction, float mipInt ) {
		float face = getFace( direction );
		float filterInt = max( cubeUV_minMipLevel - mipInt, 0.0 );
		mipInt = max( mipInt, cubeUV_minMipLevel );
		float faceSize = exp2( mipInt );
		highp vec2 uv = getUV( direction, face ) * ( faceSize - 2.0 ) + 1.0;
		if ( face > 2.0 ) {
			uv.y += faceSize;
			face -= 3.0;
		}
		uv.x += face * faceSize;
		uv.x += filterInt * 3.0 * cubeUV_minTileSize;
		uv.y += 4.0 * ( exp2( CUBEUV_MAX_MIP ) - faceSize );
		uv.x *= CUBEUV_TEXEL_WIDTH;
		uv.y *= CUBEUV_TEXEL_HEIGHT;
		#ifdef texture2DGradEXT
			return texture2DGradEXT( envMap, uv, vec2( 0.0 ), vec2( 0.0 ) ).rgb;
		#else
			return texture2D( envMap, uv ).rgb;
		#endif
	}
	#define cubeUV_r0 1.0
	#define cubeUV_m0 - 2.0
	#define cubeUV_r1 0.8
	#define cubeUV_m1 - 1.0
	#define cubeUV_r4 0.4
	#define cubeUV_m4 2.0
	#define cubeUV_r5 0.305
	#define cubeUV_m5 3.0
	#define cubeUV_r6 0.21
	#define cubeUV_m6 4.0
	float roughnessToMip( float roughness ) {
		float mip = 0.0;
		if ( roughness >= cubeUV_r1 ) {
			mip = ( cubeUV_r0 - roughness ) * ( cubeUV_m1 - cubeUV_m0 ) / ( cubeUV_r0 - cubeUV_r1 ) + cubeUV_m0;
		} else if ( roughness >= cubeUV_r4 ) {
			mip = ( cubeUV_r1 - roughness ) * ( cubeUV_m4 - cubeUV_m1 ) / ( cubeUV_r1 - cubeUV_r4 ) + cubeUV_m1;
		} else if ( roughness >= cubeUV_r5 ) {
			mip = ( cubeUV_r4 - roughness ) * ( cubeUV_m5 - cubeUV_m4 ) / ( cubeUV_r4 - cubeUV_r5 ) + cubeUV_m4;
		} else if ( roughness >= cubeUV_r6 ) {
			mip = ( cubeUV_r5 - roughness ) * ( cubeUV_m6 - cubeUV_m5 ) / ( cubeUV_r5 - cubeUV_r6 ) + cubeUV_m5;
		} else {
			mip = - 2.0 * log2( 1.16 * roughness );		}
		return mip;
	}
	vec4 textureCubeUV( sampler2D envMap, vec3 sampleDir, float roughness ) {
		float mip = clamp( roughnessToMip( roughness ), cubeUV_m0, CUBEUV_MAX_MIP );
		float mipF = fract( mip );
		float mipInt = floor( mip );
		vec3 color0 = bilinearCubeUV( envMap, sampleDir, mipInt );
		if ( mipF == 0.0 ) {
			return vec4( color0, 1.0 );
		} else {
			vec3 color1 = bilinearCubeUV( envMap, sampleDir, mipInt + 1.0 );
			return vec4( mix( color0, color1, mipF ), 1.0 );
		}
	}
#endif`,wP=`vec3 transformedNormal = objectNormal;
#ifdef USE_TANGENT
	vec3 transformedTangent = objectTangent;
#endif
#ifdef USE_BATCHING
	mat3 bm = mat3( batchingMatrix );
	transformedNormal /= vec3( dot( bm[ 0 ], bm[ 0 ] ), dot( bm[ 1 ], bm[ 1 ] ), dot( bm[ 2 ], bm[ 2 ] ) );
	transformedNormal = bm * transformedNormal;
	#ifdef USE_TANGENT
		transformedTangent = bm * transformedTangent;
	#endif
#endif
#ifdef USE_INSTANCING
	mat3 im = mat3( instanceMatrix );
	transformedNormal /= vec3( dot( im[ 0 ], im[ 0 ] ), dot( im[ 1 ], im[ 1 ] ), dot( im[ 2 ], im[ 2 ] ) );
	transformedNormal = im * transformedNormal;
	#ifdef USE_TANGENT
		transformedTangent = im * transformedTangent;
	#endif
#endif
transformedNormal = normalMatrix * transformedNormal;
#ifdef FLIP_SIDED
	transformedNormal = - transformedNormal;
#endif
#ifdef USE_TANGENT
	transformedTangent = ( modelViewMatrix * vec4( transformedTangent, 0.0 ) ).xyz;
	#ifdef FLIP_SIDED
		transformedTangent = - transformedTangent;
	#endif
#endif`,CP=`#ifdef USE_DISPLACEMENTMAP
	uniform sampler2D displacementMap;
	uniform float displacementScale;
	uniform float displacementBias;
#endif`,TP=`#ifdef USE_DISPLACEMENTMAP
	transformed += normalize( objectNormal ) * ( texture2D( displacementMap, vDisplacementMapUv ).x * displacementScale + displacementBias );
#endif`,DP=`#ifdef USE_EMISSIVEMAP
	vec4 emissiveColor = texture2D( emissiveMap, vEmissiveMapUv );
	#ifdef DECODE_VIDEO_TEXTURE_EMISSIVE
		emissiveColor = sRGBTransferEOTF( emissiveColor );
	#endif
	totalEmissiveRadiance *= emissiveColor.rgb;
#endif`,AP=`#ifdef USE_EMISSIVEMAP
	uniform sampler2D emissiveMap;
#endif`,IP="gl_FragColor = linearToOutputTexel( gl_FragColor );",RP=`vec4 LinearTransferOETF( in vec4 value ) {
	return value;
}
vec4 sRGBTransferEOTF( in vec4 value ) {
	return vec4( mix( pow( value.rgb * 0.9478672986 + vec3( 0.0521327014 ), vec3( 2.4 ) ), value.rgb * 0.0773993808, vec3( lessThanEqual( value.rgb, vec3( 0.04045 ) ) ) ), value.a );
}
vec4 sRGBTransferOETF( in vec4 value ) {
	return vec4( mix( pow( value.rgb, vec3( 0.41666 ) ) * 1.055 - vec3( 0.055 ), value.rgb * 12.92, vec3( lessThanEqual( value.rgb, vec3( 0.0031308 ) ) ) ), value.a );
}`,NP=`#ifdef USE_ENVMAP
	#ifdef ENV_WORLDPOS
		vec3 cameraToFrag;
		if ( isOrthographic ) {
			cameraToFrag = normalize( vec3( - viewMatrix[ 0 ][ 2 ], - viewMatrix[ 1 ][ 2 ], - viewMatrix[ 2 ][ 2 ] ) );
		} else {
			cameraToFrag = normalize( vWorldPosition - cameraPosition );
		}
		vec3 worldNormal = inverseTransformDirection( normal, viewMatrix );
		#ifdef ENVMAP_MODE_REFLECTION
			vec3 reflectVec = reflect( cameraToFrag, worldNormal );
		#else
			vec3 reflectVec = refract( cameraToFrag, worldNormal, refractionRatio );
		#endif
	#else
		vec3 reflectVec = vReflect;
	#endif
	#ifdef ENVMAP_TYPE_CUBE
		vec4 envColor = textureCube( envMap, envMapRotation * reflectVec );
		#ifdef ENVMAP_BLENDING_MULTIPLY
			outgoingLight = mix( outgoingLight, outgoingLight * envColor.xyz, specularStrength * reflectivity );
		#elif defined( ENVMAP_BLENDING_MIX )
			outgoingLight = mix( outgoingLight, envColor.xyz, specularStrength * reflectivity );
		#elif defined( ENVMAP_BLENDING_ADD )
			outgoingLight += envColor.xyz * specularStrength * reflectivity;
		#endif
	#endif
#endif`,PP=`#ifdef USE_ENVMAP
	uniform float envMapIntensity;
	uniform mat3 envMapRotation;
	#ifdef ENVMAP_TYPE_CUBE
		uniform samplerCube envMap;
	#else
		uniform sampler2D envMap;
	#endif
#endif`,OP=`#ifdef USE_ENVMAP
	uniform float reflectivity;
	#if defined( USE_BUMPMAP ) || defined( USE_NORMALMAP ) || defined( PHONG ) || defined( LAMBERT )
		#define ENV_WORLDPOS
	#endif
	#ifdef ENV_WORLDPOS
		varying vec3 vWorldPosition;
		uniform float refractionRatio;
	#else
		varying vec3 vReflect;
	#endif
#endif`,FP=`#ifdef USE_ENVMAP
	#if defined( USE_BUMPMAP ) || defined( USE_NORMALMAP ) || defined( PHONG ) || defined( LAMBERT )
		#define ENV_WORLDPOS
	#endif
	#ifdef ENV_WORLDPOS
		
		varying vec3 vWorldPosition;
	#else
		varying vec3 vReflect;
		uniform float refractionRatio;
	#endif
#endif`,LP=`#ifdef USE_ENVMAP
	#ifdef ENV_WORLDPOS
		vWorldPosition = worldPosition.xyz;
	#else
		vec3 cameraToVertex;
		if ( isOrthographic ) {
			cameraToVertex = normalize( vec3( - viewMatrix[ 0 ][ 2 ], - viewMatrix[ 1 ][ 2 ], - viewMatrix[ 2 ][ 2 ] ) );
		} else {
			cameraToVertex = normalize( worldPosition.xyz - cameraPosition );
		}
		vec3 worldNormal = inverseTransformDirection( transformedNormal, viewMatrix );
		#ifdef ENVMAP_MODE_REFLECTION
			vReflect = reflect( cameraToVertex, worldNormal );
		#else
			vReflect = refract( cameraToVertex, worldNormal, refractionRatio );
		#endif
	#endif
#endif`,kP=`#ifdef USE_FOG
	vFogDepth = - mvPosition.z;
#endif`,UP=`#ifdef USE_FOG
	varying float vFogDepth;
#endif`,BP=`#ifdef USE_FOG
	#ifdef FOG_EXP2
		float fogFactor = 1.0 - exp( - fogDensity * fogDensity * vFogDepth * vFogDepth );
	#else
		float fogFactor = smoothstep( fogNear, fogFar, vFogDepth );
	#endif
	gl_FragColor.rgb = mix( gl_FragColor.rgb, fogColor, fogFactor );
#endif`,VP=`#ifdef USE_FOG
	uniform vec3 fogColor;
	varying float vFogDepth;
	#ifdef FOG_EXP2
		uniform float fogDensity;
	#else
		uniform float fogNear;
		uniform float fogFar;
	#endif
#endif`,HP=`#ifdef USE_GRADIENTMAP
	uniform sampler2D gradientMap;
#endif
vec3 getGradientIrradiance( vec3 normal, vec3 lightDirection ) {
	float dotNL = dot( normal, lightDirection );
	vec2 coord = vec2( dotNL * 0.5 + 0.5, 0.0 );
	#ifdef USE_GRADIENTMAP
		return vec3( texture2D( gradientMap, coord ).r );
	#else
		vec2 fw = fwidth( coord ) * 0.5;
		return mix( vec3( 0.7 ), vec3( 1.0 ), smoothstep( 0.7 - fw.x, 0.7 + fw.x, coord.x ) );
	#endif
}`,zP=`#ifdef USE_LIGHTMAP
	uniform sampler2D lightMap;
	uniform float lightMapIntensity;
#endif`,GP=`LambertMaterial material;
material.diffuseColor = diffuseColor.rgb;
material.specularStrength = specularStrength;`,jP=`varying vec3 vViewPosition;
struct LambertMaterial {
	vec3 diffuseColor;
	float specularStrength;
};
void RE_Direct_Lambert( const in IncidentLight directLight, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in LambertMaterial material, inout ReflectedLight reflectedLight ) {
	float dotNL = saturate( dot( geometryNormal, directLight.direction ) );
	vec3 irradiance = dotNL * directLight.color;
	reflectedLight.directDiffuse += irradiance * BRDF_Lambert( material.diffuseColor );
}
void RE_IndirectDiffuse_Lambert( const in vec3 irradiance, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in LambertMaterial material, inout ReflectedLight reflectedLight ) {
	reflectedLight.indirectDiffuse += irradiance * BRDF_Lambert( material.diffuseColor );
}
#define RE_Direct				RE_Direct_Lambert
#define RE_IndirectDiffuse		RE_IndirectDiffuse_Lambert`,WP=`uniform bool receiveShadow;
uniform vec3 ambientLightColor;
#if defined( USE_LIGHT_PROBES )
	uniform vec3 lightProbe[ 9 ];
#endif
vec3 shGetIrradianceAt( in vec3 normal, in vec3 shCoefficients[ 9 ] ) {
	float x = normal.x, y = normal.y, z = normal.z;
	vec3 result = shCoefficients[ 0 ] * 0.886227;
	result += shCoefficients[ 1 ] * 2.0 * 0.511664 * y;
	result += shCoefficients[ 2 ] * 2.0 * 0.511664 * z;
	result += shCoefficients[ 3 ] * 2.0 * 0.511664 * x;
	result += shCoefficients[ 4 ] * 2.0 * 0.429043 * x * y;
	result += shCoefficients[ 5 ] * 2.0 * 0.429043 * y * z;
	result += shCoefficients[ 6 ] * ( 0.743125 * z * z - 0.247708 );
	result += shCoefficients[ 7 ] * 2.0 * 0.429043 * x * z;
	result += shCoefficients[ 8 ] * 0.429043 * ( x * x - y * y );
	return result;
}
vec3 getLightProbeIrradiance( const in vec3 lightProbe[ 9 ], const in vec3 normal ) {
	vec3 worldNormal = inverseTransformDirection( normal, viewMatrix );
	vec3 irradiance = shGetIrradianceAt( worldNormal, lightProbe );
	return irradiance;
}
vec3 getAmbientLightIrradiance( const in vec3 ambientLightColor ) {
	vec3 irradiance = ambientLightColor;
	return irradiance;
}
float getDistanceAttenuation( const in float lightDistance, const in float cutoffDistance, const in float decayExponent ) {
	float distanceFalloff = 1.0 / max( pow( lightDistance, decayExponent ), 0.01 );
	if ( cutoffDistance > 0.0 ) {
		distanceFalloff *= pow2( saturate( 1.0 - pow4( lightDistance / cutoffDistance ) ) );
	}
	return distanceFalloff;
}
float getSpotAttenuation( const in float coneCosine, const in float penumbraCosine, const in float angleCosine ) {
	return smoothstep( coneCosine, penumbraCosine, angleCosine );
}
#if NUM_DIR_LIGHTS > 0
	struct DirectionalLight {
		vec3 direction;
		vec3 color;
	};
	uniform DirectionalLight directionalLights[ NUM_DIR_LIGHTS ];
	void getDirectionalLightInfo( const in DirectionalLight directionalLight, out IncidentLight light ) {
		light.color = directionalLight.color;
		light.direction = directionalLight.direction;
		light.visible = true;
	}
#endif
#if NUM_POINT_LIGHTS > 0
	struct PointLight {
		vec3 position;
		vec3 color;
		float distance;
		float decay;
	};
	uniform PointLight pointLights[ NUM_POINT_LIGHTS ];
	void getPointLightInfo( const in PointLight pointLight, const in vec3 geometryPosition, out IncidentLight light ) {
		vec3 lVector = pointLight.position - geometryPosition;
		light.direction = normalize( lVector );
		float lightDistance = length( lVector );
		light.color = pointLight.color;
		light.color *= getDistanceAttenuation( lightDistance, pointLight.distance, pointLight.decay );
		light.visible = ( light.color != vec3( 0.0 ) );
	}
#endif
#if NUM_SPOT_LIGHTS > 0
	struct SpotLight {
		vec3 position;
		vec3 direction;
		vec3 color;
		float distance;
		float decay;
		float coneCos;
		float penumbraCos;
	};
	uniform SpotLight spotLights[ NUM_SPOT_LIGHTS ];
	void getSpotLightInfo( const in SpotLight spotLight, const in vec3 geometryPosition, out IncidentLight light ) {
		vec3 lVector = spotLight.position - geometryPosition;
		light.direction = normalize( lVector );
		float angleCos = dot( light.direction, spotLight.direction );
		float spotAttenuation = getSpotAttenuation( spotLight.coneCos, spotLight.penumbraCos, angleCos );
		if ( spotAttenuation > 0.0 ) {
			float lightDistance = length( lVector );
			light.color = spotLight.color * spotAttenuation;
			light.color *= getDistanceAttenuation( lightDistance, spotLight.distance, spotLight.decay );
			light.visible = ( light.color != vec3( 0.0 ) );
		} else {
			light.color = vec3( 0.0 );
			light.visible = false;
		}
	}
#endif
#if NUM_RECT_AREA_LIGHTS > 0
	struct RectAreaLight {
		vec3 color;
		vec3 position;
		vec3 halfWidth;
		vec3 halfHeight;
	};
	uniform sampler2D ltc_1;	uniform sampler2D ltc_2;
	uniform RectAreaLight rectAreaLights[ NUM_RECT_AREA_LIGHTS ];
#endif
#if NUM_HEMI_LIGHTS > 0
	struct HemisphereLight {
		vec3 direction;
		vec3 skyColor;
		vec3 groundColor;
	};
	uniform HemisphereLight hemisphereLights[ NUM_HEMI_LIGHTS ];
	vec3 getHemisphereLightIrradiance( const in HemisphereLight hemiLight, const in vec3 normal ) {
		float dotNL = dot( normal, hemiLight.direction );
		float hemiDiffuseWeight = 0.5 * dotNL + 0.5;
		vec3 irradiance = mix( hemiLight.groundColor, hemiLight.skyColor, hemiDiffuseWeight );
		return irradiance;
	}
#endif
#include <lightprobes_pars_fragment>`,$P=`#ifdef USE_ENVMAP
	vec3 getIBLIrradiance( const in vec3 normal ) {
		#ifdef ENVMAP_TYPE_CUBE_UV
			vec3 worldNormal = inverseTransformDirection( normal, viewMatrix );
			vec4 envMapColor = textureCubeUV( envMap, envMapRotation * worldNormal, 1.0 );
			return PI * envMapColor.rgb * envMapIntensity;
		#else
			return vec3( 0.0 );
		#endif
	}
	vec3 getIBLRadiance( const in vec3 viewDir, const in vec3 normal, const in float roughness ) {
		#ifdef ENVMAP_TYPE_CUBE_UV
			vec3 reflectVec = reflect( - viewDir, normal );
			reflectVec = normalize( mix( reflectVec, normal, pow4( roughness ) ) );
			reflectVec = inverseTransformDirection( reflectVec, viewMatrix );
			vec4 envMapColor = textureCubeUV( envMap, envMapRotation * reflectVec, roughness );
			return envMapColor.rgb * envMapIntensity;
		#else
			return vec3( 0.0 );
		#endif
	}
	#ifdef USE_ANISOTROPY
		vec3 getIBLAnisotropyRadiance( const in vec3 viewDir, const in vec3 normal, const in float roughness, const in vec3 bitangent, const in float anisotropy ) {
			#ifdef ENVMAP_TYPE_CUBE_UV
				vec3 bentNormal = cross( bitangent, viewDir );
				bentNormal = normalize( cross( bentNormal, bitangent ) );
				bentNormal = normalize( mix( bentNormal, normal, pow2( pow2( 1.0 - anisotropy * ( 1.0 - roughness ) ) ) ) );
				return getIBLRadiance( viewDir, bentNormal, roughness );
			#else
				return vec3( 0.0 );
			#endif
		}
	#endif
#endif`,qP=`ToonMaterial material;
material.diffuseColor = diffuseColor.rgb;`,XP=`varying vec3 vViewPosition;
struct ToonMaterial {
	vec3 diffuseColor;
};
void RE_Direct_Toon( const in IncidentLight directLight, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in ToonMaterial material, inout ReflectedLight reflectedLight ) {
	vec3 irradiance = getGradientIrradiance( geometryNormal, directLight.direction ) * directLight.color;
	reflectedLight.directDiffuse += irradiance * BRDF_Lambert( material.diffuseColor );
}
void RE_IndirectDiffuse_Toon( const in vec3 irradiance, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in ToonMaterial material, inout ReflectedLight reflectedLight ) {
	reflectedLight.indirectDiffuse += irradiance * BRDF_Lambert( material.diffuseColor );
}
#define RE_Direct				RE_Direct_Toon
#define RE_IndirectDiffuse		RE_IndirectDiffuse_Toon`,YP=`BlinnPhongMaterial material;
material.diffuseColor = diffuseColor.rgb;
material.specularColor = specular;
material.specularShininess = shininess;
material.specularStrength = specularStrength;`,ZP=`varying vec3 vViewPosition;
struct BlinnPhongMaterial {
	vec3 diffuseColor;
	vec3 specularColor;
	float specularShininess;
	float specularStrength;
};
void RE_Direct_BlinnPhong( const in IncidentLight directLight, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in BlinnPhongMaterial material, inout ReflectedLight reflectedLight ) {
	float dotNL = saturate( dot( geometryNormal, directLight.direction ) );
	vec3 irradiance = dotNL * directLight.color;
	reflectedLight.directDiffuse += irradiance * BRDF_Lambert( material.diffuseColor );
	reflectedLight.directSpecular += irradiance * BRDF_BlinnPhong( directLight.direction, geometryViewDir, geometryNormal, material.specularColor, material.specularShininess ) * material.specularStrength;
}
void RE_IndirectDiffuse_BlinnPhong( const in vec3 irradiance, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in BlinnPhongMaterial material, inout ReflectedLight reflectedLight ) {
	reflectedLight.indirectDiffuse += irradiance * BRDF_Lambert( material.diffuseColor );
}
#define RE_Direct				RE_Direct_BlinnPhong
#define RE_IndirectDiffuse		RE_IndirectDiffuse_BlinnPhong`,JP=`PhysicalMaterial material;
material.diffuseColor = diffuseColor.rgb;
material.diffuseContribution = diffuseColor.rgb * ( 1.0 - metalnessFactor );
material.metalness = metalnessFactor;
vec3 dxy = max( abs( dFdx( nonPerturbedNormal ) ), abs( dFdy( nonPerturbedNormal ) ) );
float geometryRoughness = max( max( dxy.x, dxy.y ), dxy.z );
material.roughness = max( roughnessFactor, 0.0525 );material.roughness += geometryRoughness;
material.roughness = min( material.roughness, 1.0 );
#ifdef IOR
	material.ior = ior;
	#ifdef USE_SPECULAR
		float specularIntensityFactor = specularIntensity;
		vec3 specularColorFactor = specularColor;
		#ifdef USE_SPECULAR_COLORMAP
			specularColorFactor *= texture2D( specularColorMap, vSpecularColorMapUv ).rgb;
		#endif
		#ifdef USE_SPECULAR_INTENSITYMAP
			specularIntensityFactor *= texture2D( specularIntensityMap, vSpecularIntensityMapUv ).a;
		#endif
		material.specularF90 = mix( specularIntensityFactor, 1.0, metalnessFactor );
	#else
		float specularIntensityFactor = 1.0;
		vec3 specularColorFactor = vec3( 1.0 );
		material.specularF90 = 1.0;
	#endif
	material.specularColor = min( pow2( ( material.ior - 1.0 ) / ( material.ior + 1.0 ) ) * specularColorFactor, vec3( 1.0 ) ) * specularIntensityFactor;
	material.specularColorBlended = mix( material.specularColor, diffuseColor.rgb, metalnessFactor );
#else
	material.specularColor = vec3( 0.04 );
	material.specularColorBlended = mix( material.specularColor, diffuseColor.rgb, metalnessFactor );
	material.specularF90 = 1.0;
#endif
#ifdef USE_CLEARCOAT
	material.clearcoat = clearcoat;
	material.clearcoatRoughness = clearcoatRoughness;
	material.clearcoatF0 = vec3( 0.04 );
	material.clearcoatF90 = 1.0;
	#ifdef USE_CLEARCOATMAP
		material.clearcoat *= texture2D( clearcoatMap, vClearcoatMapUv ).x;
	#endif
	#ifdef USE_CLEARCOAT_ROUGHNESSMAP
		material.clearcoatRoughness *= texture2D( clearcoatRoughnessMap, vClearcoatRoughnessMapUv ).y;
	#endif
	material.clearcoat = saturate( material.clearcoat );	material.clearcoatRoughness = max( material.clearcoatRoughness, 0.0525 );
	material.clearcoatRoughness += geometryRoughness;
	material.clearcoatRoughness = min( material.clearcoatRoughness, 1.0 );
#endif
#ifdef USE_DISPERSION
	material.dispersion = dispersion;
#endif
#ifdef USE_IRIDESCENCE
	material.iridescence = iridescence;
	material.iridescenceIOR = iridescenceIOR;
	#ifdef USE_IRIDESCENCEMAP
		material.iridescence *= texture2D( iridescenceMap, vIridescenceMapUv ).r;
	#endif
	#ifdef USE_IRIDESCENCE_THICKNESSMAP
		material.iridescenceThickness = (iridescenceThicknessMaximum - iridescenceThicknessMinimum) * texture2D( iridescenceThicknessMap, vIridescenceThicknessMapUv ).g + iridescenceThicknessMinimum;
	#else
		material.iridescenceThickness = iridescenceThicknessMaximum;
	#endif
#endif
#ifdef USE_SHEEN
	material.sheenColor = sheenColor;
	#ifdef USE_SHEEN_COLORMAP
		material.sheenColor *= texture2D( sheenColorMap, vSheenColorMapUv ).rgb;
	#endif
	material.sheenRoughness = clamp( sheenRoughness, 0.0001, 1.0 );
	#ifdef USE_SHEEN_ROUGHNESSMAP
		material.sheenRoughness *= texture2D( sheenRoughnessMap, vSheenRoughnessMapUv ).a;
	#endif
#endif
#ifdef USE_ANISOTROPY
	#ifdef USE_ANISOTROPYMAP
		mat2 anisotropyMat = mat2( anisotropyVector.x, anisotropyVector.y, - anisotropyVector.y, anisotropyVector.x );
		vec3 anisotropyPolar = texture2D( anisotropyMap, vAnisotropyMapUv ).rgb;
		vec2 anisotropyV = anisotropyMat * normalize( 2.0 * anisotropyPolar.rg - vec2( 1.0 ) ) * anisotropyPolar.b;
	#else
		vec2 anisotropyV = anisotropyVector;
	#endif
	material.anisotropy = length( anisotropyV );
	if( material.anisotropy == 0.0 ) {
		anisotropyV = vec2( 1.0, 0.0 );
	} else {
		anisotropyV /= material.anisotropy;
		material.anisotropy = saturate( material.anisotropy );
	}
	material.alphaT = mix( pow2( material.roughness ), 1.0, pow2( material.anisotropy ) );
	material.anisotropyT = tbn[ 0 ] * anisotropyV.x + tbn[ 1 ] * anisotropyV.y;
	material.anisotropyB = tbn[ 1 ] * anisotropyV.x - tbn[ 0 ] * anisotropyV.y;
#endif`,KP=`uniform sampler2D dfgLUT;
struct PhysicalMaterial {
	vec3 diffuseColor;
	vec3 diffuseContribution;
	vec3 specularColor;
	vec3 specularColorBlended;
	float roughness;
	float metalness;
	float specularF90;
	float dispersion;
	#ifdef USE_CLEARCOAT
		float clearcoat;
		float clearcoatRoughness;
		vec3 clearcoatF0;
		float clearcoatF90;
	#endif
	#ifdef USE_IRIDESCENCE
		float iridescence;
		float iridescenceIOR;
		float iridescenceThickness;
		vec3 iridescenceFresnel;
		vec3 iridescenceF0;
		vec3 iridescenceFresnelDielectric;
		vec3 iridescenceFresnelMetallic;
	#endif
	#ifdef USE_SHEEN
		vec3 sheenColor;
		float sheenRoughness;
	#endif
	#ifdef IOR
		float ior;
	#endif
	#ifdef USE_TRANSMISSION
		float transmission;
		float transmissionAlpha;
		float thickness;
		float attenuationDistance;
		vec3 attenuationColor;
	#endif
	#ifdef USE_ANISOTROPY
		float anisotropy;
		float alphaT;
		vec3 anisotropyT;
		vec3 anisotropyB;
	#endif
};
vec3 clearcoatSpecularDirect = vec3( 0.0 );
vec3 clearcoatSpecularIndirect = vec3( 0.0 );
vec3 sheenSpecularDirect = vec3( 0.0 );
vec3 sheenSpecularIndirect = vec3(0.0 );
vec3 Schlick_to_F0( const in vec3 f, const in float f90, const in float dotVH ) {
    float x = clamp( 1.0 - dotVH, 0.0, 1.0 );
    float x2 = x * x;
    float x5 = clamp( x * x2 * x2, 0.0, 0.9999 );
    return ( f - vec3( f90 ) * x5 ) / ( 1.0 - x5 );
}
float V_GGX_SmithCorrelated( const in float alpha, const in float dotNL, const in float dotNV ) {
	float a2 = pow2( alpha );
	float gv = dotNL * sqrt( a2 + ( 1.0 - a2 ) * pow2( dotNV ) );
	float gl = dotNV * sqrt( a2 + ( 1.0 - a2 ) * pow2( dotNL ) );
	return 0.5 / max( gv + gl, EPSILON );
}
float D_GGX( const in float alpha, const in float dotNH ) {
	float a2 = pow2( alpha );
	float denom = pow2( dotNH ) * ( a2 - 1.0 ) + 1.0;
	return RECIPROCAL_PI * a2 / pow2( denom );
}
#ifdef USE_ANISOTROPY
	float V_GGX_SmithCorrelated_Anisotropic( const in float alphaT, const in float alphaB, const in float dotTV, const in float dotBV, const in float dotTL, const in float dotBL, const in float dotNV, const in float dotNL ) {
		float gv = dotNL * length( vec3( alphaT * dotTV, alphaB * dotBV, dotNV ) );
		float gl = dotNV * length( vec3( alphaT * dotTL, alphaB * dotBL, dotNL ) );
		return 0.5 / max( gv + gl, EPSILON );
	}
	float D_GGX_Anisotropic( const in float alphaT, const in float alphaB, const in float dotNH, const in float dotTH, const in float dotBH ) {
		float a2 = alphaT * alphaB;
		highp vec3 v = vec3( alphaB * dotTH, alphaT * dotBH, a2 * dotNH );
		highp float v2 = dot( v, v );
		float w2 = a2 / v2;
		return RECIPROCAL_PI * a2 * pow2 ( w2 );
	}
#endif
#ifdef USE_CLEARCOAT
	vec3 BRDF_GGX_Clearcoat( const in vec3 lightDir, const in vec3 viewDir, const in vec3 normal, const in PhysicalMaterial material) {
		vec3 f0 = material.clearcoatF0;
		float f90 = material.clearcoatF90;
		float roughness = material.clearcoatRoughness;
		float alpha = pow2( roughness );
		vec3 halfDir = normalize( lightDir + viewDir );
		float dotNL = saturate( dot( normal, lightDir ) );
		float dotNV = saturate( dot( normal, viewDir ) );
		float dotNH = saturate( dot( normal, halfDir ) );
		float dotVH = saturate( dot( viewDir, halfDir ) );
		vec3 F = F_Schlick( f0, f90, dotVH );
		float V = V_GGX_SmithCorrelated( alpha, dotNL, dotNV );
		float D = D_GGX( alpha, dotNH );
		return F * ( V * D );
	}
#endif
vec3 BRDF_GGX( const in vec3 lightDir, const in vec3 viewDir, const in vec3 normal, const in PhysicalMaterial material ) {
	vec3 f0 = material.specularColorBlended;
	float f90 = material.specularF90;
	float roughness = material.roughness;
	float alpha = pow2( roughness );
	vec3 halfDir = normalize( lightDir + viewDir );
	float dotNL = saturate( dot( normal, lightDir ) );
	float dotNV = saturate( dot( normal, viewDir ) );
	float dotNH = saturate( dot( normal, halfDir ) );
	float dotVH = saturate( dot( viewDir, halfDir ) );
	vec3 F = F_Schlick( f0, f90, dotVH );
	#ifdef USE_IRIDESCENCE
		F = mix( F, material.iridescenceFresnel, material.iridescence );
	#endif
	#ifdef USE_ANISOTROPY
		float dotTL = dot( material.anisotropyT, lightDir );
		float dotTV = dot( material.anisotropyT, viewDir );
		float dotTH = dot( material.anisotropyT, halfDir );
		float dotBL = dot( material.anisotropyB, lightDir );
		float dotBV = dot( material.anisotropyB, viewDir );
		float dotBH = dot( material.anisotropyB, halfDir );
		float V = V_GGX_SmithCorrelated_Anisotropic( material.alphaT, alpha, dotTV, dotBV, dotTL, dotBL, dotNV, dotNL );
		float D = D_GGX_Anisotropic( material.alphaT, alpha, dotNH, dotTH, dotBH );
	#else
		float V = V_GGX_SmithCorrelated( alpha, dotNL, dotNV );
		float D = D_GGX( alpha, dotNH );
	#endif
	return F * ( V * D );
}
vec2 LTC_Uv( const in vec3 N, const in vec3 V, const in float roughness ) {
	const float LUT_SIZE = 64.0;
	const float LUT_SCALE = ( LUT_SIZE - 1.0 ) / LUT_SIZE;
	const float LUT_BIAS = 0.5 / LUT_SIZE;
	float dotNV = saturate( dot( N, V ) );
	vec2 uv = vec2( roughness, sqrt( 1.0 - dotNV ) );
	uv = uv * LUT_SCALE + LUT_BIAS;
	return uv;
}
float LTC_ClippedSphereFormFactor( const in vec3 f ) {
	float l = length( f );
	return max( ( l * l + f.z ) / ( l + 1.0 ), 0.0 );
}
vec3 LTC_EdgeVectorFormFactor( const in vec3 v1, const in vec3 v2 ) {
	float x = dot( v1, v2 );
	float y = abs( x );
	float a = 0.8543985 + ( 0.4965155 + 0.0145206 * y ) * y;
	float b = 3.4175940 + ( 4.1616724 + y ) * y;
	float v = a / b;
	float theta_sintheta = ( x > 0.0 ) ? v : 0.5 * inversesqrt( max( 1.0 - x * x, 1e-7 ) ) - v;
	return cross( v1, v2 ) * theta_sintheta;
}
vec3 LTC_Evaluate( const in vec3 N, const in vec3 V, const in vec3 P, const in mat3 mInv, const in vec3 rectCoords[ 4 ] ) {
	vec3 v1 = rectCoords[ 1 ] - rectCoords[ 0 ];
	vec3 v2 = rectCoords[ 3 ] - rectCoords[ 0 ];
	vec3 lightNormal = cross( v1, v2 );
	if( dot( lightNormal, P - rectCoords[ 0 ] ) < 0.0 ) return vec3( 0.0 );
	vec3 T1, T2;
	T1 = normalize( V - N * dot( V, N ) );
	T2 = - cross( N, T1 );
	mat3 mat = mInv * transpose( mat3( T1, T2, N ) );
	vec3 coords[ 4 ];
	coords[ 0 ] = mat * ( rectCoords[ 0 ] - P );
	coords[ 1 ] = mat * ( rectCoords[ 1 ] - P );
	coords[ 2 ] = mat * ( rectCoords[ 2 ] - P );
	coords[ 3 ] = mat * ( rectCoords[ 3 ] - P );
	coords[ 0 ] = normalize( coords[ 0 ] );
	coords[ 1 ] = normalize( coords[ 1 ] );
	coords[ 2 ] = normalize( coords[ 2 ] );
	coords[ 3 ] = normalize( coords[ 3 ] );
	vec3 vectorFormFactor = vec3( 0.0 );
	vectorFormFactor += LTC_EdgeVectorFormFactor( coords[ 0 ], coords[ 1 ] );
	vectorFormFactor += LTC_EdgeVectorFormFactor( coords[ 1 ], coords[ 2 ] );
	vectorFormFactor += LTC_EdgeVectorFormFactor( coords[ 2 ], coords[ 3 ] );
	vectorFormFactor += LTC_EdgeVectorFormFactor( coords[ 3 ], coords[ 0 ] );
	float result = LTC_ClippedSphereFormFactor( vectorFormFactor );
	return vec3( result );
}
#if defined( USE_SHEEN )
float D_Charlie( float roughness, float dotNH ) {
	float alpha = pow2( roughness );
	float invAlpha = 1.0 / alpha;
	float cos2h = dotNH * dotNH;
	float sin2h = max( 1.0 - cos2h, 0.0078125 );
	return ( 2.0 + invAlpha ) * pow( sin2h, invAlpha * 0.5 ) / ( 2.0 * PI );
}
float V_Neubelt( float dotNV, float dotNL ) {
	return saturate( 1.0 / ( 4.0 * ( dotNL + dotNV - dotNL * dotNV ) ) );
}
vec3 BRDF_Sheen( const in vec3 lightDir, const in vec3 viewDir, const in vec3 normal, vec3 sheenColor, const in float sheenRoughness ) {
	vec3 halfDir = normalize( lightDir + viewDir );
	float dotNL = saturate( dot( normal, lightDir ) );
	float dotNV = saturate( dot( normal, viewDir ) );
	float dotNH = saturate( dot( normal, halfDir ) );
	float D = D_Charlie( sheenRoughness, dotNH );
	float V = V_Neubelt( dotNV, dotNL );
	return sheenColor * ( D * V );
}
#endif
float IBLSheenBRDF( const in vec3 normal, const in vec3 viewDir, const in float roughness ) {
	float dotNV = saturate( dot( normal, viewDir ) );
	float r2 = roughness * roughness;
	float rInv = 1.0 / ( roughness + 0.1 );
	float a = -1.9362 + 1.0678 * roughness + 0.4573 * r2 - 0.8469 * rInv;
	float b = -0.6014 + 0.5538 * roughness - 0.4670 * r2 - 0.1255 * rInv;
	float DG = exp( a * dotNV + b );
	return saturate( DG );
}
vec3 EnvironmentBRDF( const in vec3 normal, const in vec3 viewDir, const in vec3 specularColor, const in float specularF90, const in float roughness ) {
	float dotNV = saturate( dot( normal, viewDir ) );
	vec2 fab = texture2D( dfgLUT, vec2( roughness, dotNV ) ).rg;
	return specularColor * fab.x + specularF90 * fab.y;
}
#ifdef USE_IRIDESCENCE
void computeMultiscatteringIridescence( const in vec3 normal, const in vec3 viewDir, const in vec3 specularColor, const in float specularF90, const in float iridescence, const in vec3 iridescenceF0, const in float roughness, inout vec3 singleScatter, inout vec3 multiScatter ) {
#else
void computeMultiscattering( const in vec3 normal, const in vec3 viewDir, const in vec3 specularColor, const in float specularF90, const in float roughness, inout vec3 singleScatter, inout vec3 multiScatter ) {
#endif
	float dotNV = saturate( dot( normal, viewDir ) );
	vec2 fab = texture2D( dfgLUT, vec2( roughness, dotNV ) ).rg;
	#ifdef USE_IRIDESCENCE
		vec3 Fr = mix( specularColor, iridescenceF0, iridescence );
	#else
		vec3 Fr = specularColor;
	#endif
	vec3 FssEss = Fr * fab.x + specularF90 * fab.y;
	float Ess = fab.x + fab.y;
	float Ems = 1.0 - Ess;
	vec3 Favg = Fr + ( 1.0 - Fr ) * 0.047619;	vec3 Fms = FssEss * Favg / ( 1.0 - Ems * Favg );
	singleScatter += FssEss;
	multiScatter += Fms * Ems;
}
vec3 BRDF_GGX_Multiscatter( const in vec3 lightDir, const in vec3 viewDir, const in vec3 normal, const in PhysicalMaterial material ) {
	vec3 singleScatter = BRDF_GGX( lightDir, viewDir, normal, material );
	float dotNL = saturate( dot( normal, lightDir ) );
	float dotNV = saturate( dot( normal, viewDir ) );
	vec2 dfgV = texture2D( dfgLUT, vec2( material.roughness, dotNV ) ).rg;
	vec2 dfgL = texture2D( dfgLUT, vec2( material.roughness, dotNL ) ).rg;
	vec3 FssEss_V = material.specularColorBlended * dfgV.x + material.specularF90 * dfgV.y;
	vec3 FssEss_L = material.specularColorBlended * dfgL.x + material.specularF90 * dfgL.y;
	float Ess_V = dfgV.x + dfgV.y;
	float Ess_L = dfgL.x + dfgL.y;
	float Ems_V = 1.0 - Ess_V;
	float Ems_L = 1.0 - Ess_L;
	vec3 Favg = material.specularColorBlended + ( 1.0 - material.specularColorBlended ) * 0.047619;
	vec3 Fms = FssEss_V * FssEss_L * Favg / ( 1.0 - Ems_V * Ems_L * Favg + EPSILON );
	float compensationFactor = Ems_V * Ems_L;
	vec3 multiScatter = Fms * compensationFactor;
	return singleScatter + multiScatter;
}
#if NUM_RECT_AREA_LIGHTS > 0
	void RE_Direct_RectArea_Physical( const in RectAreaLight rectAreaLight, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in PhysicalMaterial material, inout ReflectedLight reflectedLight ) {
		vec3 normal = geometryNormal;
		vec3 viewDir = geometryViewDir;
		vec3 position = geometryPosition;
		vec3 lightPos = rectAreaLight.position;
		vec3 halfWidth = rectAreaLight.halfWidth;
		vec3 halfHeight = rectAreaLight.halfHeight;
		vec3 lightColor = rectAreaLight.color;
		float roughness = material.roughness;
		vec3 rectCoords[ 4 ];
		rectCoords[ 0 ] = lightPos + halfWidth - halfHeight;		rectCoords[ 1 ] = lightPos - halfWidth - halfHeight;
		rectCoords[ 2 ] = lightPos - halfWidth + halfHeight;
		rectCoords[ 3 ] = lightPos + halfWidth + halfHeight;
		vec2 uv = LTC_Uv( normal, viewDir, roughness );
		vec4 t1 = texture2D( ltc_1, uv );
		vec4 t2 = texture2D( ltc_2, uv );
		mat3 mInv = mat3(
			vec3( t1.x, 0, t1.y ),
			vec3(    0, 1,    0 ),
			vec3( t1.z, 0, t1.w )
		);
		vec3 fresnel = ( material.specularColorBlended * t2.x + ( material.specularF90 - material.specularColorBlended ) * t2.y );
		reflectedLight.directSpecular += lightColor * fresnel * LTC_Evaluate( normal, viewDir, position, mInv, rectCoords );
		reflectedLight.directDiffuse += lightColor * material.diffuseContribution * LTC_Evaluate( normal, viewDir, position, mat3( 1.0 ), rectCoords );
		#ifdef USE_CLEARCOAT
			vec3 Ncc = geometryClearcoatNormal;
			vec2 uvClearcoat = LTC_Uv( Ncc, viewDir, material.clearcoatRoughness );
			vec4 t1Clearcoat = texture2D( ltc_1, uvClearcoat );
			vec4 t2Clearcoat = texture2D( ltc_2, uvClearcoat );
			mat3 mInvClearcoat = mat3(
				vec3( t1Clearcoat.x, 0, t1Clearcoat.y ),
				vec3(             0, 1,             0 ),
				vec3( t1Clearcoat.z, 0, t1Clearcoat.w )
			);
			vec3 fresnelClearcoat = material.clearcoatF0 * t2Clearcoat.x + ( material.clearcoatF90 - material.clearcoatF0 ) * t2Clearcoat.y;
			clearcoatSpecularDirect += lightColor * fresnelClearcoat * LTC_Evaluate( Ncc, viewDir, position, mInvClearcoat, rectCoords );
		#endif
	}
#endif
void RE_Direct_Physical( const in IncidentLight directLight, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in PhysicalMaterial material, inout ReflectedLight reflectedLight ) {
	float dotNL = saturate( dot( geometryNormal, directLight.direction ) );
	vec3 irradiance = dotNL * directLight.color;
	#ifdef USE_CLEARCOAT
		float dotNLcc = saturate( dot( geometryClearcoatNormal, directLight.direction ) );
		vec3 ccIrradiance = dotNLcc * directLight.color;
		clearcoatSpecularDirect += ccIrradiance * BRDF_GGX_Clearcoat( directLight.direction, geometryViewDir, geometryClearcoatNormal, material );
	#endif
	#ifdef USE_SHEEN
 
 		sheenSpecularDirect += irradiance * BRDF_Sheen( directLight.direction, geometryViewDir, geometryNormal, material.sheenColor, material.sheenRoughness );
 
 		float sheenAlbedoV = IBLSheenBRDF( geometryNormal, geometryViewDir, material.sheenRoughness );
 		float sheenAlbedoL = IBLSheenBRDF( geometryNormal, directLight.direction, material.sheenRoughness );
 
 		float sheenEnergyComp = 1.0 - max3( material.sheenColor ) * max( sheenAlbedoV, sheenAlbedoL );
 
 		irradiance *= sheenEnergyComp;
 
 	#endif
	reflectedLight.directSpecular += irradiance * BRDF_GGX_Multiscatter( directLight.direction, geometryViewDir, geometryNormal, material );
	reflectedLight.directDiffuse += irradiance * BRDF_Lambert( material.diffuseContribution );
}
void RE_IndirectDiffuse_Physical( const in vec3 irradiance, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in PhysicalMaterial material, inout ReflectedLight reflectedLight ) {
	vec3 diffuse = irradiance * BRDF_Lambert( material.diffuseContribution );
	#ifdef USE_SHEEN
		float sheenAlbedo = IBLSheenBRDF( geometryNormal, geometryViewDir, material.sheenRoughness );
		float sheenEnergyComp = 1.0 - max3( material.sheenColor ) * sheenAlbedo;
		diffuse *= sheenEnergyComp;
	#endif
	reflectedLight.indirectDiffuse += diffuse;
}
void RE_IndirectSpecular_Physical( const in vec3 radiance, const in vec3 irradiance, const in vec3 clearcoatRadiance, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in PhysicalMaterial material, inout ReflectedLight reflectedLight) {
	#ifdef USE_CLEARCOAT
		clearcoatSpecularIndirect += clearcoatRadiance * EnvironmentBRDF( geometryClearcoatNormal, geometryViewDir, material.clearcoatF0, material.clearcoatF90, material.clearcoatRoughness );
	#endif
	#ifdef USE_SHEEN
		sheenSpecularIndirect += irradiance * material.sheenColor * IBLSheenBRDF( geometryNormal, geometryViewDir, material.sheenRoughness ) * RECIPROCAL_PI;
 	#endif
	vec3 singleScatteringDielectric = vec3( 0.0 );
	vec3 multiScatteringDielectric = vec3( 0.0 );
	vec3 singleScatteringMetallic = vec3( 0.0 );
	vec3 multiScatteringMetallic = vec3( 0.0 );
	#ifdef USE_IRIDESCENCE
		computeMultiscatteringIridescence( geometryNormal, geometryViewDir, material.specularColor, material.specularF90, material.iridescence, material.iridescenceFresnelDielectric, material.roughness, singleScatteringDielectric, multiScatteringDielectric );
		computeMultiscatteringIridescence( geometryNormal, geometryViewDir, material.diffuseColor, material.specularF90, material.iridescence, material.iridescenceFresnelMetallic, material.roughness, singleScatteringMetallic, multiScatteringMetallic );
	#else
		computeMultiscattering( geometryNormal, geometryViewDir, material.specularColor, material.specularF90, material.roughness, singleScatteringDielectric, multiScatteringDielectric );
		computeMultiscattering( geometryNormal, geometryViewDir, material.diffuseColor, material.specularF90, material.roughness, singleScatteringMetallic, multiScatteringMetallic );
	#endif
	vec3 singleScattering = mix( singleScatteringDielectric, singleScatteringMetallic, material.metalness );
	vec3 multiScattering = mix( multiScatteringDielectric, multiScatteringMetallic, material.metalness );
	vec3 totalScatteringDielectric = singleScatteringDielectric + multiScatteringDielectric;
	vec3 diffuse = material.diffuseContribution * ( 1.0 - totalScatteringDielectric );
	vec3 cosineWeightedIrradiance = irradiance * RECIPROCAL_PI;
	vec3 indirectSpecular = radiance * singleScattering;
	indirectSpecular += multiScattering * cosineWeightedIrradiance;
	vec3 indirectDiffuse = diffuse * cosineWeightedIrradiance;
	#ifdef USE_SHEEN
		float sheenAlbedo = IBLSheenBRDF( geometryNormal, geometryViewDir, material.sheenRoughness );
		float sheenEnergyComp = 1.0 - max3( material.sheenColor ) * sheenAlbedo;
		indirectSpecular *= sheenEnergyComp;
		indirectDiffuse *= sheenEnergyComp;
	#endif
	reflectedLight.indirectSpecular += indirectSpecular;
	reflectedLight.indirectDiffuse += indirectDiffuse;
}
#define RE_Direct				RE_Direct_Physical
#define RE_Direct_RectArea		RE_Direct_RectArea_Physical
#define RE_IndirectDiffuse		RE_IndirectDiffuse_Physical
#define RE_IndirectSpecular		RE_IndirectSpecular_Physical
float computeSpecularOcclusion( const in float dotNV, const in float ambientOcclusion, const in float roughness ) {
	return saturate( pow( dotNV + ambientOcclusion, exp2( - 16.0 * roughness - 1.0 ) ) - 1.0 + ambientOcclusion );
}`,QP=`
vec3 geometryPosition = - vViewPosition;
vec3 geometryNormal = normal;
vec3 geometryViewDir = ( isOrthographic ) ? vec3( 0, 0, 1 ) : normalize( vViewPosition );
vec3 geometryClearcoatNormal = vec3( 0.0 );
#ifdef USE_CLEARCOAT
	geometryClearcoatNormal = clearcoatNormal;
#endif
#ifdef USE_IRIDESCENCE
	float dotNVi = saturate( dot( normal, geometryViewDir ) );
	if ( material.iridescenceThickness == 0.0 ) {
		material.iridescence = 0.0;
	} else {
		material.iridescence = saturate( material.iridescence );
	}
	if ( material.iridescence > 0.0 ) {
		material.iridescenceFresnelDielectric = evalIridescence( 1.0, material.iridescenceIOR, dotNVi, material.iridescenceThickness, material.specularColor );
		material.iridescenceFresnelMetallic = evalIridescence( 1.0, material.iridescenceIOR, dotNVi, material.iridescenceThickness, material.diffuseColor );
		material.iridescenceFresnel = mix( material.iridescenceFresnelDielectric, material.iridescenceFresnelMetallic, material.metalness );
		material.iridescenceF0 = Schlick_to_F0( material.iridescenceFresnel, 1.0, dotNVi );
	}
#endif
IncidentLight directLight;
#if ( NUM_POINT_LIGHTS > 0 ) && defined( RE_Direct )
	PointLight pointLight;
	#if defined( USE_SHADOWMAP ) && NUM_POINT_LIGHT_SHADOWS > 0
	PointLightShadow pointLightShadow;
	#endif
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_POINT_LIGHTS; i ++ ) {
		pointLight = pointLights[ i ];
		getPointLightInfo( pointLight, geometryPosition, directLight );
		#if defined( USE_SHADOWMAP ) && ( UNROLLED_LOOP_INDEX < NUM_POINT_LIGHT_SHADOWS ) && ( defined( SHADOWMAP_TYPE_PCF ) || defined( SHADOWMAP_TYPE_BASIC ) )
		pointLightShadow = pointLightShadows[ i ];
		directLight.color *= ( directLight.visible && receiveShadow ) ? getPointShadow( pointShadowMap[ i ], pointLightShadow.shadowMapSize, pointLightShadow.shadowIntensity, pointLightShadow.shadowBias, pointLightShadow.shadowRadius, vPointShadowCoord[ i ], pointLightShadow.shadowCameraNear, pointLightShadow.shadowCameraFar ) : 1.0;
		#endif
		RE_Direct( directLight, geometryPosition, geometryNormal, geometryViewDir, geometryClearcoatNormal, material, reflectedLight );
	}
	#pragma unroll_loop_end
#endif
#if ( NUM_SPOT_LIGHTS > 0 ) && defined( RE_Direct )
	SpotLight spotLight;
	vec4 spotColor;
	vec3 spotLightCoord;
	bool inSpotLightMap;
	#if defined( USE_SHADOWMAP ) && NUM_SPOT_LIGHT_SHADOWS > 0
	SpotLightShadow spotLightShadow;
	#endif
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_SPOT_LIGHTS; i ++ ) {
		spotLight = spotLights[ i ];
		getSpotLightInfo( spotLight, geometryPosition, directLight );
		#if ( UNROLLED_LOOP_INDEX < NUM_SPOT_LIGHT_SHADOWS_WITH_MAPS )
		#define SPOT_LIGHT_MAP_INDEX UNROLLED_LOOP_INDEX
		#elif ( UNROLLED_LOOP_INDEX < NUM_SPOT_LIGHT_SHADOWS )
		#define SPOT_LIGHT_MAP_INDEX NUM_SPOT_LIGHT_MAPS
		#else
		#define SPOT_LIGHT_MAP_INDEX ( UNROLLED_LOOP_INDEX - NUM_SPOT_LIGHT_SHADOWS + NUM_SPOT_LIGHT_SHADOWS_WITH_MAPS )
		#endif
		#if ( SPOT_LIGHT_MAP_INDEX < NUM_SPOT_LIGHT_MAPS )
			spotLightCoord = vSpotLightCoord[ i ].xyz / vSpotLightCoord[ i ].w;
			inSpotLightMap = all( lessThan( abs( spotLightCoord * 2. - 1. ), vec3( 1.0 ) ) );
			spotColor = texture2D( spotLightMap[ SPOT_LIGHT_MAP_INDEX ], spotLightCoord.xy );
			directLight.color = inSpotLightMap ? directLight.color * spotColor.rgb : directLight.color;
		#endif
		#undef SPOT_LIGHT_MAP_INDEX
		#if defined( USE_SHADOWMAP ) && ( UNROLLED_LOOP_INDEX < NUM_SPOT_LIGHT_SHADOWS )
		spotLightShadow = spotLightShadows[ i ];
		directLight.color *= ( directLight.visible && receiveShadow ) ? getShadow( spotShadowMap[ i ], spotLightShadow.shadowMapSize, spotLightShadow.shadowIntensity, spotLightShadow.shadowBias, spotLightShadow.shadowRadius, vSpotLightCoord[ i ] ) : 1.0;
		#endif
		RE_Direct( directLight, geometryPosition, geometryNormal, geometryViewDir, geometryClearcoatNormal, material, reflectedLight );
	}
	#pragma unroll_loop_end
#endif
#if ( NUM_DIR_LIGHTS > 0 ) && defined( RE_Direct )
	DirectionalLight directionalLight;
	#if defined( USE_SHADOWMAP ) && NUM_DIR_LIGHT_SHADOWS > 0
	DirectionalLightShadow directionalLightShadow;
	#endif
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_DIR_LIGHTS; i ++ ) {
		directionalLight = directionalLights[ i ];
		getDirectionalLightInfo( directionalLight, directLight );
		#if defined( USE_SHADOWMAP ) && ( UNROLLED_LOOP_INDEX < NUM_DIR_LIGHT_SHADOWS )
		directionalLightShadow = directionalLightShadows[ i ];
		directLight.color *= ( directLight.visible && receiveShadow ) ? getShadow( directionalShadowMap[ i ], directionalLightShadow.shadowMapSize, directionalLightShadow.shadowIntensity, directionalLightShadow.shadowBias, directionalLightShadow.shadowRadius, vDirectionalShadowCoord[ i ] ) : 1.0;
		#endif
		RE_Direct( directLight, geometryPosition, geometryNormal, geometryViewDir, geometryClearcoatNormal, material, reflectedLight );
	}
	#pragma unroll_loop_end
#endif
#if ( NUM_RECT_AREA_LIGHTS > 0 ) && defined( RE_Direct_RectArea )
	RectAreaLight rectAreaLight;
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_RECT_AREA_LIGHTS; i ++ ) {
		rectAreaLight = rectAreaLights[ i ];
		RE_Direct_RectArea( rectAreaLight, geometryPosition, geometryNormal, geometryViewDir, geometryClearcoatNormal, material, reflectedLight );
	}
	#pragma unroll_loop_end
#endif
#if defined( RE_IndirectDiffuse )
	vec3 iblIrradiance = vec3( 0.0 );
	vec3 irradiance = getAmbientLightIrradiance( ambientLightColor );
	#if defined( USE_LIGHT_PROBES )
		irradiance += getLightProbeIrradiance( lightProbe, geometryNormal );
	#endif
	#if ( NUM_HEMI_LIGHTS > 0 )
		#pragma unroll_loop_start
		for ( int i = 0; i < NUM_HEMI_LIGHTS; i ++ ) {
			irradiance += getHemisphereLightIrradiance( hemisphereLights[ i ], geometryNormal );
		}
		#pragma unroll_loop_end
	#endif
	#ifdef USE_LIGHT_PROBES_GRID
		vec3 probeWorldPos = ( ( vec4( geometryPosition, 1.0 ) - viewMatrix[ 3 ] ) * viewMatrix ).xyz;
		vec3 probeWorldNormal = inverseTransformDirection( geometryNormal, viewMatrix );
		irradiance += getLightProbeGridIrradiance( probeWorldPos, probeWorldNormal );
	#endif
#endif
#if defined( RE_IndirectSpecular )
	vec3 radiance = vec3( 0.0 );
	vec3 clearcoatRadiance = vec3( 0.0 );
#endif`,eO=`#if defined( RE_IndirectDiffuse )
	#ifdef USE_LIGHTMAP
		vec4 lightMapTexel = texture2D( lightMap, vLightMapUv );
		vec3 lightMapIrradiance = lightMapTexel.rgb * lightMapIntensity;
		irradiance += lightMapIrradiance;
	#endif
	#if defined( USE_ENVMAP ) && defined( ENVMAP_TYPE_CUBE_UV )
		#if defined( STANDARD ) || defined( LAMBERT ) || defined( PHONG )
			iblIrradiance += getIBLIrradiance( geometryNormal );
		#endif
	#endif
#endif
#if defined( USE_ENVMAP ) && defined( RE_IndirectSpecular )
	#ifdef USE_ANISOTROPY
		radiance += getIBLAnisotropyRadiance( geometryViewDir, geometryNormal, material.roughness, material.anisotropyB, material.anisotropy );
	#else
		radiance += getIBLRadiance( geometryViewDir, geometryNormal, material.roughness );
	#endif
	#ifdef USE_CLEARCOAT
		clearcoatRadiance += getIBLRadiance( geometryViewDir, geometryClearcoatNormal, material.clearcoatRoughness );
	#endif
#endif`,tO=`#if defined( RE_IndirectDiffuse )
	#if defined( LAMBERT ) || defined( PHONG )
		irradiance += iblIrradiance;
	#endif
	RE_IndirectDiffuse( irradiance, geometryPosition, geometryNormal, geometryViewDir, geometryClearcoatNormal, material, reflectedLight );
#endif
#if defined( RE_IndirectSpecular )
	RE_IndirectSpecular( radiance, iblIrradiance, clearcoatRadiance, geometryPosition, geometryNormal, geometryViewDir, geometryClearcoatNormal, material, reflectedLight );
#endif`,nO=`#ifdef USE_LIGHT_PROBES_GRID
uniform highp sampler3D probesSH;
uniform vec3 probesMin;
uniform vec3 probesMax;
uniform vec3 probesResolution;
vec3 getLightProbeGridIrradiance( vec3 worldPos, vec3 worldNormal ) {
	vec3 res = probesResolution;
	vec3 gridRange = probesMax - probesMin;
	vec3 resMinusOne = res - 1.0;
	vec3 probeSpacing = gridRange / resMinusOne;
	vec3 samplePos = worldPos + worldNormal * probeSpacing * 0.5;
	vec3 uvw = clamp( ( samplePos - probesMin ) / gridRange, 0.0, 1.0 );
	uvw = uvw * resMinusOne / res + 0.5 / res;
	float nz          = res.z;
	float paddedSlices = nz + 2.0;
	float atlasDepth  = 7.0 * paddedSlices;
	float uvZBase     = uvw.z * nz + 1.0;
	vec4 s0 = texture( probesSH, vec3( uvw.xy, ( uvZBase                       ) / atlasDepth ) );
	vec4 s1 = texture( probesSH, vec3( uvw.xy, ( uvZBase +       paddedSlices   ) / atlasDepth ) );
	vec4 s2 = texture( probesSH, vec3( uvw.xy, ( uvZBase + 2.0 * paddedSlices   ) / atlasDepth ) );
	vec4 s3 = texture( probesSH, vec3( uvw.xy, ( uvZBase + 3.0 * paddedSlices   ) / atlasDepth ) );
	vec4 s4 = texture( probesSH, vec3( uvw.xy, ( uvZBase + 4.0 * paddedSlices   ) / atlasDepth ) );
	vec4 s5 = texture( probesSH, vec3( uvw.xy, ( uvZBase + 5.0 * paddedSlices   ) / atlasDepth ) );
	vec4 s6 = texture( probesSH, vec3( uvw.xy, ( uvZBase + 6.0 * paddedSlices   ) / atlasDepth ) );
	vec3 c0 = s0.xyz;
	vec3 c1 = vec3( s0.w, s1.xy );
	vec3 c2 = vec3( s1.zw, s2.x );
	vec3 c3 = s2.yzw;
	vec3 c4 = s3.xyz;
	vec3 c5 = vec3( s3.w, s4.xy );
	vec3 c6 = vec3( s4.zw, s5.x );
	vec3 c7 = s5.yzw;
	vec3 c8 = s6.xyz;
	float x = worldNormal.x, y = worldNormal.y, z = worldNormal.z;
	vec3 result = c0 * 0.886227;
	result += c1 * 2.0 * 0.511664 * y;
	result += c2 * 2.0 * 0.511664 * z;
	result += c3 * 2.0 * 0.511664 * x;
	result += c4 * 2.0 * 0.429043 * x * y;
	result += c5 * 2.0 * 0.429043 * y * z;
	result += c6 * ( 0.743125 * z * z - 0.247708 );
	result += c7 * 2.0 * 0.429043 * x * z;
	result += c8 * 0.429043 * ( x * x - y * y );
	return max( result, vec3( 0.0 ) );
}
#endif`,iO=`#if defined( USE_LOGARITHMIC_DEPTH_BUFFER )
	gl_FragDepth = vIsPerspective == 0.0 ? gl_FragCoord.z : log2( vFragDepth ) * logDepthBufFC * 0.5;
#endif`,rO=`#if defined( USE_LOGARITHMIC_DEPTH_BUFFER )
	uniform float logDepthBufFC;
	varying float vFragDepth;
	varying float vIsPerspective;
#endif`,sO=`#ifdef USE_LOGARITHMIC_DEPTH_BUFFER
	varying float vFragDepth;
	varying float vIsPerspective;
#endif`,oO=`#ifdef USE_LOGARITHMIC_DEPTH_BUFFER
	vFragDepth = 1.0 + gl_Position.w;
	vIsPerspective = float( isPerspectiveMatrix( projectionMatrix ) );
#endif`,aO=`#ifdef USE_MAP
	vec4 sampledDiffuseColor = texture2D( map, vMapUv );
	#ifdef DECODE_VIDEO_TEXTURE
		sampledDiffuseColor = sRGBTransferEOTF( sampledDiffuseColor );
	#endif
	diffuseColor *= sampledDiffuseColor;
#endif`,cO=`#ifdef USE_MAP
	uniform sampler2D map;
#endif`,lO=`#if defined( USE_MAP ) || defined( USE_ALPHAMAP )
	#if defined( USE_POINTS_UV )
		vec2 uv = vUv;
	#else
		vec2 uv = ( uvTransform * vec3( gl_PointCoord.x, 1.0 - gl_PointCoord.y, 1 ) ).xy;
	#endif
#endif
#ifdef USE_MAP
	diffuseColor *= texture2D( map, uv );
#endif
#ifdef USE_ALPHAMAP
	diffuseColor.a *= texture2D( alphaMap, uv ).g;
#endif`,uO=`#if defined( USE_POINTS_UV )
	varying vec2 vUv;
#else
	#if defined( USE_MAP ) || defined( USE_ALPHAMAP )
		uniform mat3 uvTransform;
	#endif
#endif
#ifdef USE_MAP
	uniform sampler2D map;
#endif
#ifdef USE_ALPHAMAP
	uniform sampler2D alphaMap;
#endif`,dO=`float metalnessFactor = metalness;
#ifdef USE_METALNESSMAP
	vec4 texelMetalness = texture2D( metalnessMap, vMetalnessMapUv );
	metalnessFactor *= texelMetalness.b;
#endif`,fO=`#ifdef USE_METALNESSMAP
	uniform sampler2D metalnessMap;
#endif`,hO=`#ifdef USE_INSTANCING_MORPH
	float morphTargetInfluences[ MORPHTARGETS_COUNT ];
	float morphTargetBaseInfluence = texelFetch( morphTexture, ivec2( 0, gl_InstanceID ), 0 ).r;
	for ( int i = 0; i < MORPHTARGETS_COUNT; i ++ ) {
		morphTargetInfluences[i] =  texelFetch( morphTexture, ivec2( i + 1, gl_InstanceID ), 0 ).r;
	}
#endif`,pO=`#if defined( USE_MORPHCOLORS )
	vColor *= morphTargetBaseInfluence;
	for ( int i = 0; i < MORPHTARGETS_COUNT; i ++ ) {
		#if defined( USE_COLOR_ALPHA )
			if ( morphTargetInfluences[ i ] != 0.0 ) vColor += getMorph( gl_VertexID, i, 2 ) * morphTargetInfluences[ i ];
		#elif defined( USE_COLOR )
			if ( morphTargetInfluences[ i ] != 0.0 ) vColor += getMorph( gl_VertexID, i, 2 ).rgb * morphTargetInfluences[ i ];
		#endif
	}
#endif`,mO=`#ifdef USE_MORPHNORMALS
	objectNormal *= morphTargetBaseInfluence;
	for ( int i = 0; i < MORPHTARGETS_COUNT; i ++ ) {
		if ( morphTargetInfluences[ i ] != 0.0 ) objectNormal += getMorph( gl_VertexID, i, 1 ).xyz * morphTargetInfluences[ i ];
	}
#endif`,gO=`#ifdef USE_MORPHTARGETS
	#ifndef USE_INSTANCING_MORPH
		uniform float morphTargetBaseInfluence;
		uniform float morphTargetInfluences[ MORPHTARGETS_COUNT ];
	#endif
	uniform sampler2DArray morphTargetsTexture;
	uniform ivec2 morphTargetsTextureSize;
	vec4 getMorph( const in int vertexIndex, const in int morphTargetIndex, const in int offset ) {
		int texelIndex = vertexIndex * MORPHTARGETS_TEXTURE_STRIDE + offset;
		int y = texelIndex / morphTargetsTextureSize.x;
		int x = texelIndex - y * morphTargetsTextureSize.x;
		ivec3 morphUV = ivec3( x, y, morphTargetIndex );
		return texelFetch( morphTargetsTexture, morphUV, 0 );
	}
#endif`,vO=`#ifdef USE_MORPHTARGETS
	transformed *= morphTargetBaseInfluence;
	for ( int i = 0; i < MORPHTARGETS_COUNT; i ++ ) {
		if ( morphTargetInfluences[ i ] != 0.0 ) transformed += getMorph( gl_VertexID, i, 0 ).xyz * morphTargetInfluences[ i ];
	}
#endif`,yO=`float faceDirection = gl_FrontFacing ? 1.0 : - 1.0;
#ifdef FLAT_SHADED
	vec3 fdx = dFdx( vViewPosition );
	vec3 fdy = dFdy( vViewPosition );
	vec3 normal = normalize( cross( fdx, fdy ) );
#else
	vec3 normal = normalize( vNormal );
	#ifdef DOUBLE_SIDED
		normal *= faceDirection;
	#endif
#endif
#if defined( USE_NORMALMAP_TANGENTSPACE ) || defined( USE_CLEARCOAT_NORMALMAP ) || defined( USE_ANISOTROPY )
	#ifdef USE_TANGENT
		mat3 tbn = mat3( normalize( vTangent ), normalize( vBitangent ), normal );
	#else
		mat3 tbn = getTangentFrame( - vViewPosition, normal,
		#if defined( USE_NORMALMAP )
			vNormalMapUv
		#elif defined( USE_CLEARCOAT_NORMALMAP )
			vClearcoatNormalMapUv
		#else
			vUv
		#endif
		);
	#endif
	#if defined( DOUBLE_SIDED ) && ! defined( FLAT_SHADED )
		tbn[0] *= faceDirection;
		tbn[1] *= faceDirection;
	#endif
#endif
#ifdef USE_CLEARCOAT_NORMALMAP
	#ifdef USE_TANGENT
		mat3 tbn2 = mat3( normalize( vTangent ), normalize( vBitangent ), normal );
	#else
		mat3 tbn2 = getTangentFrame( - vViewPosition, normal, vClearcoatNormalMapUv );
	#endif
	#if defined( DOUBLE_SIDED ) && ! defined( FLAT_SHADED )
		tbn2[0] *= faceDirection;
		tbn2[1] *= faceDirection;
	#endif
#endif
vec3 nonPerturbedNormal = normal;`,_O=`#ifdef USE_NORMALMAP_OBJECTSPACE
	normal = texture2D( normalMap, vNormalMapUv ).xyz * 2.0 - 1.0;
	#ifdef FLIP_SIDED
		normal = - normal;
	#endif
	#ifdef DOUBLE_SIDED
		normal = normal * faceDirection;
	#endif
	normal = normalize( normalMatrix * normal );
#elif defined( USE_NORMALMAP_TANGENTSPACE )
	vec3 mapN = texture2D( normalMap, vNormalMapUv ).xyz * 2.0 - 1.0;
	#if defined( USE_PACKED_NORMALMAP )
		mapN = vec3( mapN.xy, sqrt( saturate( 1.0 - dot( mapN.xy, mapN.xy ) ) ) );
	#endif
	mapN.xy *= normalScale;
	normal = normalize( tbn * mapN );
#elif defined( USE_BUMPMAP )
	normal = perturbNormalArb( - vViewPosition, normal, dHdxy_fwd(), faceDirection );
#endif`,xO=`#ifndef FLAT_SHADED
	varying vec3 vNormal;
	#ifdef USE_TANGENT
		varying vec3 vTangent;
		varying vec3 vBitangent;
	#endif
#endif`,MO=`#ifndef FLAT_SHADED
	varying vec3 vNormal;
	#ifdef USE_TANGENT
		varying vec3 vTangent;
		varying vec3 vBitangent;
	#endif
#endif`,bO=`#ifndef FLAT_SHADED
	vNormal = normalize( transformedNormal );
	#ifdef USE_TANGENT
		vTangent = normalize( transformedTangent );
		vBitangent = normalize( cross( vNormal, vTangent ) * tangent.w );
	#endif
#endif`,SO=`#ifdef USE_NORMALMAP
	uniform sampler2D normalMap;
	uniform vec2 normalScale;
#endif
#ifdef USE_NORMALMAP_OBJECTSPACE
	uniform mat3 normalMatrix;
#endif
#if ! defined ( USE_TANGENT ) && ( defined ( USE_NORMALMAP_TANGENTSPACE ) || defined ( USE_CLEARCOAT_NORMALMAP ) || defined( USE_ANISOTROPY ) )
	mat3 getTangentFrame( vec3 eye_pos, vec3 surf_norm, vec2 uv ) {
		vec3 q0 = dFdx( eye_pos.xyz );
		vec3 q1 = dFdy( eye_pos.xyz );
		vec2 st0 = dFdx( uv.st );
		vec2 st1 = dFdy( uv.st );
		vec3 N = surf_norm;
		vec3 q1perp = cross( q1, N );
		vec3 q0perp = cross( N, q0 );
		vec3 T = q1perp * st0.x + q0perp * st1.x;
		vec3 B = q1perp * st0.y + q0perp * st1.y;
		float det = max( dot( T, T ), dot( B, B ) );
		float scale = ( det == 0.0 ) ? 0.0 : inversesqrt( det );
		return mat3( T * scale, B * scale, N );
	}
#endif`,EO=`#ifdef USE_CLEARCOAT
	vec3 clearcoatNormal = nonPerturbedNormal;
#endif`,wO=`#ifdef USE_CLEARCOAT_NORMALMAP
	vec3 clearcoatMapN = texture2D( clearcoatNormalMap, vClearcoatNormalMapUv ).xyz * 2.0 - 1.0;
	clearcoatMapN.xy *= clearcoatNormalScale;
	clearcoatNormal = normalize( tbn2 * clearcoatMapN );
#endif`,CO=`#ifdef USE_CLEARCOATMAP
	uniform sampler2D clearcoatMap;
#endif
#ifdef USE_CLEARCOAT_NORMALMAP
	uniform sampler2D clearcoatNormalMap;
	uniform vec2 clearcoatNormalScale;
#endif
#ifdef USE_CLEARCOAT_ROUGHNESSMAP
	uniform sampler2D clearcoatRoughnessMap;
#endif`,TO=`#ifdef USE_IRIDESCENCEMAP
	uniform sampler2D iridescenceMap;
#endif
#ifdef USE_IRIDESCENCE_THICKNESSMAP
	uniform sampler2D iridescenceThicknessMap;
#endif`,DO=`#ifdef OPAQUE
diffuseColor.a = 1.0;
#endif
#ifdef USE_TRANSMISSION
diffuseColor.a *= material.transmissionAlpha;
#endif
gl_FragColor = vec4( outgoingLight, diffuseColor.a );`,AO=`vec3 packNormalToRGB( const in vec3 normal ) {
	return normalize( normal ) * 0.5 + 0.5;
}
vec3 unpackRGBToNormal( const in vec3 rgb ) {
	return 2.0 * rgb.xyz - 1.0;
}
const float PackUpscale = 256. / 255.;const float UnpackDownscale = 255. / 256.;const float ShiftRight8 = 1. / 256.;
const float Inv255 = 1. / 255.;
const vec4 PackFactors = vec4( 1.0, 256.0, 256.0 * 256.0, 256.0 * 256.0 * 256.0 );
const vec2 UnpackFactors2 = vec2( UnpackDownscale, 1.0 / PackFactors.g );
const vec3 UnpackFactors3 = vec3( UnpackDownscale / PackFactors.rg, 1.0 / PackFactors.b );
const vec4 UnpackFactors4 = vec4( UnpackDownscale / PackFactors.rgb, 1.0 / PackFactors.a );
vec4 packDepthToRGBA( const in float v ) {
	if( v <= 0.0 )
		return vec4( 0., 0., 0., 0. );
	if( v >= 1.0 )
		return vec4( 1., 1., 1., 1. );
	float vuf;
	float af = modf( v * PackFactors.a, vuf );
	float bf = modf( vuf * ShiftRight8, vuf );
	float gf = modf( vuf * ShiftRight8, vuf );
	return vec4( vuf * Inv255, gf * PackUpscale, bf * PackUpscale, af );
}
vec3 packDepthToRGB( const in float v ) {
	if( v <= 0.0 )
		return vec3( 0., 0., 0. );
	if( v >= 1.0 )
		return vec3( 1., 1., 1. );
	float vuf;
	float bf = modf( v * PackFactors.b, vuf );
	float gf = modf( vuf * ShiftRight8, vuf );
	return vec3( vuf * Inv255, gf * PackUpscale, bf );
}
vec2 packDepthToRG( const in float v ) {
	if( v <= 0.0 )
		return vec2( 0., 0. );
	if( v >= 1.0 )
		return vec2( 1., 1. );
	float vuf;
	float gf = modf( v * 256., vuf );
	return vec2( vuf * Inv255, gf );
}
float unpackRGBAToDepth( const in vec4 v ) {
	return dot( v, UnpackFactors4 );
}
float unpackRGBToDepth( const in vec3 v ) {
	return dot( v, UnpackFactors3 );
}
float unpackRGToDepth( const in vec2 v ) {
	return v.r * UnpackFactors2.r + v.g * UnpackFactors2.g;
}
vec4 pack2HalfToRGBA( const in vec2 v ) {
	vec4 r = vec4( v.x, fract( v.x * 255.0 ), v.y, fract( v.y * 255.0 ) );
	return vec4( r.x - r.y / 255.0, r.y, r.z - r.w / 255.0, r.w );
}
vec2 unpackRGBATo2Half( const in vec4 v ) {
	return vec2( v.x + ( v.y / 255.0 ), v.z + ( v.w / 255.0 ) );
}
float viewZToOrthographicDepth( const in float viewZ, const in float near, const in float far ) {
	return ( viewZ + near ) / ( near - far );
}
float orthographicDepthToViewZ( const in float depth, const in float near, const in float far ) {
	#ifdef USE_REVERSED_DEPTH_BUFFER
	
		return depth * ( far - near ) - far;
	#else
		return depth * ( near - far ) - near;
	#endif
}
float viewZToPerspectiveDepth( const in float viewZ, const in float near, const in float far ) {
	return ( ( near + viewZ ) * far ) / ( ( far - near ) * viewZ );
}
float perspectiveDepthToViewZ( const in float depth, const in float near, const in float far ) {
	
	#ifdef USE_REVERSED_DEPTH_BUFFER
		return ( near * far ) / ( ( near - far ) * depth - near );
	#else
		return ( near * far ) / ( ( far - near ) * depth - far );
	#endif
}`,IO=`#ifdef PREMULTIPLIED_ALPHA
	gl_FragColor.rgb *= gl_FragColor.a;
#endif`,RO=`vec4 mvPosition = vec4( transformed, 1.0 );
#ifdef USE_BATCHING
	mvPosition = batchingMatrix * mvPosition;
#endif
#ifdef USE_INSTANCING
	mvPosition = instanceMatrix * mvPosition;
#endif
mvPosition = modelViewMatrix * mvPosition;
gl_Position = projectionMatrix * mvPosition;`,NO=`#ifdef DITHERING
	gl_FragColor.rgb = dithering( gl_FragColor.rgb );
#endif`,PO=`#ifdef DITHERING
	vec3 dithering( vec3 color ) {
		float grid_position = rand( gl_FragCoord.xy );
		vec3 dither_shift_RGB = vec3( 0.25 / 255.0, -0.25 / 255.0, 0.25 / 255.0 );
		dither_shift_RGB = mix( 2.0 * dither_shift_RGB, -2.0 * dither_shift_RGB, grid_position );
		return color + dither_shift_RGB;
	}
#endif`,OO=`float roughnessFactor = roughness;
#ifdef USE_ROUGHNESSMAP
	vec4 texelRoughness = texture2D( roughnessMap, vRoughnessMapUv );
	roughnessFactor *= texelRoughness.g;
#endif`,FO=`#ifdef USE_ROUGHNESSMAP
	uniform sampler2D roughnessMap;
#endif`,LO=`#if NUM_SPOT_LIGHT_COORDS > 0
	varying vec4 vSpotLightCoord[ NUM_SPOT_LIGHT_COORDS ];
#endif
#if NUM_SPOT_LIGHT_MAPS > 0
	uniform sampler2D spotLightMap[ NUM_SPOT_LIGHT_MAPS ];
#endif
#ifdef USE_SHADOWMAP
	#if NUM_DIR_LIGHT_SHADOWS > 0
		#if defined( SHADOWMAP_TYPE_PCF )
			uniform sampler2DShadow directionalShadowMap[ NUM_DIR_LIGHT_SHADOWS ];
		#else
			uniform sampler2D directionalShadowMap[ NUM_DIR_LIGHT_SHADOWS ];
		#endif
		varying vec4 vDirectionalShadowCoord[ NUM_DIR_LIGHT_SHADOWS ];
		struct DirectionalLightShadow {
			float shadowIntensity;
			float shadowBias;
			float shadowNormalBias;
			float shadowRadius;
			vec2 shadowMapSize;
		};
		uniform DirectionalLightShadow directionalLightShadows[ NUM_DIR_LIGHT_SHADOWS ];
	#endif
	#if NUM_SPOT_LIGHT_SHADOWS > 0
		#if defined( SHADOWMAP_TYPE_PCF )
			uniform sampler2DShadow spotShadowMap[ NUM_SPOT_LIGHT_SHADOWS ];
		#else
			uniform sampler2D spotShadowMap[ NUM_SPOT_LIGHT_SHADOWS ];
		#endif
		struct SpotLightShadow {
			float shadowIntensity;
			float shadowBias;
			float shadowNormalBias;
			float shadowRadius;
			vec2 shadowMapSize;
		};
		uniform SpotLightShadow spotLightShadows[ NUM_SPOT_LIGHT_SHADOWS ];
	#endif
	#if NUM_POINT_LIGHT_SHADOWS > 0
		#if defined( SHADOWMAP_TYPE_PCF )
			uniform samplerCubeShadow pointShadowMap[ NUM_POINT_LIGHT_SHADOWS ];
		#elif defined( SHADOWMAP_TYPE_BASIC )
			uniform samplerCube pointShadowMap[ NUM_POINT_LIGHT_SHADOWS ];
		#endif
		varying vec4 vPointShadowCoord[ NUM_POINT_LIGHT_SHADOWS ];
		struct PointLightShadow {
			float shadowIntensity;
			float shadowBias;
			float shadowNormalBias;
			float shadowRadius;
			vec2 shadowMapSize;
			float shadowCameraNear;
			float shadowCameraFar;
		};
		uniform PointLightShadow pointLightShadows[ NUM_POINT_LIGHT_SHADOWS ];
	#endif
	#if defined( SHADOWMAP_TYPE_PCF )
		float interleavedGradientNoise( vec2 position ) {
			return fract( 52.9829189 * fract( dot( position, vec2( 0.06711056, 0.00583715 ) ) ) );
		}
		vec2 vogelDiskSample( int sampleIndex, int samplesCount, float phi ) {
			const float goldenAngle = 2.399963229728653;
			float r = sqrt( ( float( sampleIndex ) + 0.5 ) / float( samplesCount ) );
			float theta = float( sampleIndex ) * goldenAngle + phi;
			return vec2( cos( theta ), sin( theta ) ) * r;
		}
	#endif
	#if defined( SHADOWMAP_TYPE_PCF )
		float getShadow( sampler2DShadow shadowMap, vec2 shadowMapSize, float shadowIntensity, float shadowBias, float shadowRadius, vec4 shadowCoord ) {
			float shadow = 1.0;
			shadowCoord.xyz /= shadowCoord.w;
			shadowCoord.z += shadowBias;
			bool inFrustum = shadowCoord.x >= 0.0 && shadowCoord.x <= 1.0 && shadowCoord.y >= 0.0 && shadowCoord.y <= 1.0;
			bool frustumTest = inFrustum && shadowCoord.z <= 1.0;
			if ( frustumTest ) {
				vec2 texelSize = vec2( 1.0 ) / shadowMapSize;
				float radius = shadowRadius * texelSize.x;
				float phi = interleavedGradientNoise( gl_FragCoord.xy ) * PI2;
				shadow = (
					texture( shadowMap, vec3( shadowCoord.xy + vogelDiskSample( 0, 5, phi ) * radius, shadowCoord.z ) ) +
					texture( shadowMap, vec3( shadowCoord.xy + vogelDiskSample( 1, 5, phi ) * radius, shadowCoord.z ) ) +
					texture( shadowMap, vec3( shadowCoord.xy + vogelDiskSample( 2, 5, phi ) * radius, shadowCoord.z ) ) +
					texture( shadowMap, vec3( shadowCoord.xy + vogelDiskSample( 3, 5, phi ) * radius, shadowCoord.z ) ) +
					texture( shadowMap, vec3( shadowCoord.xy + vogelDiskSample( 4, 5, phi ) * radius, shadowCoord.z ) )
				) * 0.2;
			}
			return mix( 1.0, shadow, shadowIntensity );
		}
	#elif defined( SHADOWMAP_TYPE_VSM )
		float getShadow( sampler2D shadowMap, vec2 shadowMapSize, float shadowIntensity, float shadowBias, float shadowRadius, vec4 shadowCoord ) {
			float shadow = 1.0;
			shadowCoord.xyz /= shadowCoord.w;
			#ifdef USE_REVERSED_DEPTH_BUFFER
				shadowCoord.z -= shadowBias;
			#else
				shadowCoord.z += shadowBias;
			#endif
			bool inFrustum = shadowCoord.x >= 0.0 && shadowCoord.x <= 1.0 && shadowCoord.y >= 0.0 && shadowCoord.y <= 1.0;
			bool frustumTest = inFrustum && shadowCoord.z <= 1.0;
			if ( frustumTest ) {
				vec2 distribution = texture2D( shadowMap, shadowCoord.xy ).rg;
				float mean = distribution.x;
				float variance = distribution.y * distribution.y;
				#ifdef USE_REVERSED_DEPTH_BUFFER
					float hard_shadow = step( mean, shadowCoord.z );
				#else
					float hard_shadow = step( shadowCoord.z, mean );
				#endif
				
				if ( hard_shadow == 1.0 ) {
					shadow = 1.0;
				} else {
					variance = max( variance, 0.0000001 );
					float d = shadowCoord.z - mean;
					float p_max = variance / ( variance + d * d );
					p_max = clamp( ( p_max - 0.3 ) / 0.65, 0.0, 1.0 );
					shadow = max( hard_shadow, p_max );
				}
			}
			return mix( 1.0, shadow, shadowIntensity );
		}
	#else
		float getShadow( sampler2D shadowMap, vec2 shadowMapSize, float shadowIntensity, float shadowBias, float shadowRadius, vec4 shadowCoord ) {
			float shadow = 1.0;
			shadowCoord.xyz /= shadowCoord.w;
			#ifdef USE_REVERSED_DEPTH_BUFFER
				shadowCoord.z -= shadowBias;
			#else
				shadowCoord.z += shadowBias;
			#endif
			bool inFrustum = shadowCoord.x >= 0.0 && shadowCoord.x <= 1.0 && shadowCoord.y >= 0.0 && shadowCoord.y <= 1.0;
			bool frustumTest = inFrustum && shadowCoord.z <= 1.0;
			if ( frustumTest ) {
				float depth = texture2D( shadowMap, shadowCoord.xy ).r;
				#ifdef USE_REVERSED_DEPTH_BUFFER
					shadow = step( depth, shadowCoord.z );
				#else
					shadow = step( shadowCoord.z, depth );
				#endif
			}
			return mix( 1.0, shadow, shadowIntensity );
		}
	#endif
	#if NUM_POINT_LIGHT_SHADOWS > 0
	#if defined( SHADOWMAP_TYPE_PCF )
	float getPointShadow( samplerCubeShadow shadowMap, vec2 shadowMapSize, float shadowIntensity, float shadowBias, float shadowRadius, vec4 shadowCoord, float shadowCameraNear, float shadowCameraFar ) {
		float shadow = 1.0;
		vec3 lightToPosition = shadowCoord.xyz;
		vec3 bd3D = normalize( lightToPosition );
		vec3 absVec = abs( lightToPosition );
		float viewSpaceZ = max( max( absVec.x, absVec.y ), absVec.z );
		if ( viewSpaceZ - shadowCameraFar <= 0.0 && viewSpaceZ - shadowCameraNear >= 0.0 ) {
			#ifdef USE_REVERSED_DEPTH_BUFFER
				float dp = ( shadowCameraNear * ( shadowCameraFar - viewSpaceZ ) ) / ( viewSpaceZ * ( shadowCameraFar - shadowCameraNear ) );
				dp -= shadowBias;
			#else
				float dp = ( shadowCameraFar * ( viewSpaceZ - shadowCameraNear ) ) / ( viewSpaceZ * ( shadowCameraFar - shadowCameraNear ) );
				dp += shadowBias;
			#endif
			float texelSize = shadowRadius / shadowMapSize.x;
			vec3 absDir = abs( bd3D );
			vec3 tangent = absDir.x > absDir.z ? vec3( 0.0, 1.0, 0.0 ) : vec3( 1.0, 0.0, 0.0 );
			tangent = normalize( cross( bd3D, tangent ) );
			vec3 bitangent = cross( bd3D, tangent );
			float phi = interleavedGradientNoise( gl_FragCoord.xy ) * PI2;
			vec2 sample0 = vogelDiskSample( 0, 5, phi );
			vec2 sample1 = vogelDiskSample( 1, 5, phi );
			vec2 sample2 = vogelDiskSample( 2, 5, phi );
			vec2 sample3 = vogelDiskSample( 3, 5, phi );
			vec2 sample4 = vogelDiskSample( 4, 5, phi );
			shadow = (
				texture( shadowMap, vec4( bd3D + ( tangent * sample0.x + bitangent * sample0.y ) * texelSize, dp ) ) +
				texture( shadowMap, vec4( bd3D + ( tangent * sample1.x + bitangent * sample1.y ) * texelSize, dp ) ) +
				texture( shadowMap, vec4( bd3D + ( tangent * sample2.x + bitangent * sample2.y ) * texelSize, dp ) ) +
				texture( shadowMap, vec4( bd3D + ( tangent * sample3.x + bitangent * sample3.y ) * texelSize, dp ) ) +
				texture( shadowMap, vec4( bd3D + ( tangent * sample4.x + bitangent * sample4.y ) * texelSize, dp ) )
			) * 0.2;
		}
		return mix( 1.0, shadow, shadowIntensity );
	}
	#elif defined( SHADOWMAP_TYPE_BASIC )
	float getPointShadow( samplerCube shadowMap, vec2 shadowMapSize, float shadowIntensity, float shadowBias, float shadowRadius, vec4 shadowCoord, float shadowCameraNear, float shadowCameraFar ) {
		float shadow = 1.0;
		vec3 lightToPosition = shadowCoord.xyz;
		vec3 absVec = abs( lightToPosition );
		float viewSpaceZ = max( max( absVec.x, absVec.y ), absVec.z );
		if ( viewSpaceZ - shadowCameraFar <= 0.0 && viewSpaceZ - shadowCameraNear >= 0.0 ) {
			float dp = ( shadowCameraFar * ( viewSpaceZ - shadowCameraNear ) ) / ( viewSpaceZ * ( shadowCameraFar - shadowCameraNear ) );
			dp += shadowBias;
			vec3 bd3D = normalize( lightToPosition );
			float depth = textureCube( shadowMap, bd3D ).r;
			#ifdef USE_REVERSED_DEPTH_BUFFER
				depth = 1.0 - depth;
			#endif
			shadow = step( dp, depth );
		}
		return mix( 1.0, shadow, shadowIntensity );
	}
	#endif
	#endif
#endif`,kO=`#if NUM_SPOT_LIGHT_COORDS > 0
	uniform mat4 spotLightMatrix[ NUM_SPOT_LIGHT_COORDS ];
	varying vec4 vSpotLightCoord[ NUM_SPOT_LIGHT_COORDS ];
#endif
#ifdef USE_SHADOWMAP
	#if NUM_DIR_LIGHT_SHADOWS > 0
		uniform mat4 directionalShadowMatrix[ NUM_DIR_LIGHT_SHADOWS ];
		varying vec4 vDirectionalShadowCoord[ NUM_DIR_LIGHT_SHADOWS ];
		struct DirectionalLightShadow {
			float shadowIntensity;
			float shadowBias;
			float shadowNormalBias;
			float shadowRadius;
			vec2 shadowMapSize;
		};
		uniform DirectionalLightShadow directionalLightShadows[ NUM_DIR_LIGHT_SHADOWS ];
	#endif
	#if NUM_SPOT_LIGHT_SHADOWS > 0
		struct SpotLightShadow {
			float shadowIntensity;
			float shadowBias;
			float shadowNormalBias;
			float shadowRadius;
			vec2 shadowMapSize;
		};
		uniform SpotLightShadow spotLightShadows[ NUM_SPOT_LIGHT_SHADOWS ];
	#endif
	#if NUM_POINT_LIGHT_SHADOWS > 0
		uniform mat4 pointShadowMatrix[ NUM_POINT_LIGHT_SHADOWS ];
		varying vec4 vPointShadowCoord[ NUM_POINT_LIGHT_SHADOWS ];
		struct PointLightShadow {
			float shadowIntensity;
			float shadowBias;
			float shadowNormalBias;
			float shadowRadius;
			vec2 shadowMapSize;
			float shadowCameraNear;
			float shadowCameraFar;
		};
		uniform PointLightShadow pointLightShadows[ NUM_POINT_LIGHT_SHADOWS ];
	#endif
#endif`,UO=`#if ( defined( USE_SHADOWMAP ) && ( NUM_DIR_LIGHT_SHADOWS > 0 || NUM_POINT_LIGHT_SHADOWS > 0 ) ) || ( NUM_SPOT_LIGHT_COORDS > 0 )
	#ifdef HAS_NORMAL
		vec3 shadowWorldNormal = inverseTransformDirection( transformedNormal, viewMatrix );
	#else
		vec3 shadowWorldNormal = vec3( 0.0 );
	#endif
	vec4 shadowWorldPosition;
#endif
#if defined( USE_SHADOWMAP )
	#if NUM_DIR_LIGHT_SHADOWS > 0
		#pragma unroll_loop_start
		for ( int i = 0; i < NUM_DIR_LIGHT_SHADOWS; i ++ ) {
			shadowWorldPosition = worldPosition + vec4( shadowWorldNormal * directionalLightShadows[ i ].shadowNormalBias, 0 );
			vDirectionalShadowCoord[ i ] = directionalShadowMatrix[ i ] * shadowWorldPosition;
		}
		#pragma unroll_loop_end
	#endif
	#if NUM_POINT_LIGHT_SHADOWS > 0
		#pragma unroll_loop_start
		for ( int i = 0; i < NUM_POINT_LIGHT_SHADOWS; i ++ ) {
			shadowWorldPosition = worldPosition + vec4( shadowWorldNormal * pointLightShadows[ i ].shadowNormalBias, 0 );
			vPointShadowCoord[ i ] = pointShadowMatrix[ i ] * shadowWorldPosition;
		}
		#pragma unroll_loop_end
	#endif
#endif
#if NUM_SPOT_LIGHT_COORDS > 0
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_SPOT_LIGHT_COORDS; i ++ ) {
		shadowWorldPosition = worldPosition;
		#if ( defined( USE_SHADOWMAP ) && UNROLLED_LOOP_INDEX < NUM_SPOT_LIGHT_SHADOWS )
			shadowWorldPosition.xyz += shadowWorldNormal * spotLightShadows[ i ].shadowNormalBias;
		#endif
		vSpotLightCoord[ i ] = spotLightMatrix[ i ] * shadowWorldPosition;
	}
	#pragma unroll_loop_end
#endif`,BO=`float getShadowMask() {
	float shadow = 1.0;
	#ifdef USE_SHADOWMAP
	#if NUM_DIR_LIGHT_SHADOWS > 0
	DirectionalLightShadow directionalLight;
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_DIR_LIGHT_SHADOWS; i ++ ) {
		directionalLight = directionalLightShadows[ i ];
		shadow *= receiveShadow ? getShadow( directionalShadowMap[ i ], directionalLight.shadowMapSize, directionalLight.shadowIntensity, directionalLight.shadowBias, directionalLight.shadowRadius, vDirectionalShadowCoord[ i ] ) : 1.0;
	}
	#pragma unroll_loop_end
	#endif
	#if NUM_SPOT_LIGHT_SHADOWS > 0
	SpotLightShadow spotLight;
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_SPOT_LIGHT_SHADOWS; i ++ ) {
		spotLight = spotLightShadows[ i ];
		shadow *= receiveShadow ? getShadow( spotShadowMap[ i ], spotLight.shadowMapSize, spotLight.shadowIntensity, spotLight.shadowBias, spotLight.shadowRadius, vSpotLightCoord[ i ] ) : 1.0;
	}
	#pragma unroll_loop_end
	#endif
	#if NUM_POINT_LIGHT_SHADOWS > 0 && ( defined( SHADOWMAP_TYPE_PCF ) || defined( SHADOWMAP_TYPE_BASIC ) )
	PointLightShadow pointLight;
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_POINT_LIGHT_SHADOWS; i ++ ) {
		pointLight = pointLightShadows[ i ];
		shadow *= receiveShadow ? getPointShadow( pointShadowMap[ i ], pointLight.shadowMapSize, pointLight.shadowIntensity, pointLight.shadowBias, pointLight.shadowRadius, vPointShadowCoord[ i ], pointLight.shadowCameraNear, pointLight.shadowCameraFar ) : 1.0;
	}
	#pragma unroll_loop_end
	#endif
	#endif
	return shadow;
}`,VO=`#ifdef USE_SKINNING
	mat4 boneMatX = getBoneMatrix( skinIndex.x );
	mat4 boneMatY = getBoneMatrix( skinIndex.y );
	mat4 boneMatZ = getBoneMatrix( skinIndex.z );
	mat4 boneMatW = getBoneMatrix( skinIndex.w );
#endif`,HO=`#ifdef USE_SKINNING
	uniform mat4 bindMatrix;
	uniform mat4 bindMatrixInverse;
	uniform highp sampler2D boneTexture;
	mat4 getBoneMatrix( const in float i ) {
		int size = textureSize( boneTexture, 0 ).x;
		int j = int( i ) * 4;
		int x = j % size;
		int y = j / size;
		vec4 v1 = texelFetch( boneTexture, ivec2( x, y ), 0 );
		vec4 v2 = texelFetch( boneTexture, ivec2( x + 1, y ), 0 );
		vec4 v3 = texelFetch( boneTexture, ivec2( x + 2, y ), 0 );
		vec4 v4 = texelFetch( boneTexture, ivec2( x + 3, y ), 0 );
		return mat4( v1, v2, v3, v4 );
	}
#endif`,zO=`#ifdef USE_SKINNING
	vec4 skinVertex = bindMatrix * vec4( transformed, 1.0 );
	vec4 skinned = vec4( 0.0 );
	skinned += boneMatX * skinVertex * skinWeight.x;
	skinned += boneMatY * skinVertex * skinWeight.y;
	skinned += boneMatZ * skinVertex * skinWeight.z;
	skinned += boneMatW * skinVertex * skinWeight.w;
	transformed = ( bindMatrixInverse * skinned ).xyz;
#endif`,GO=`#ifdef USE_SKINNING
	mat4 skinMatrix = mat4( 0.0 );
	skinMatrix += skinWeight.x * boneMatX;
	skinMatrix += skinWeight.y * boneMatY;
	skinMatrix += skinWeight.z * boneMatZ;
	skinMatrix += skinWeight.w * boneMatW;
	skinMatrix = bindMatrixInverse * skinMatrix * bindMatrix;
	objectNormal = vec4( skinMatrix * vec4( objectNormal, 0.0 ) ).xyz;
	#ifdef USE_TANGENT
		objectTangent = vec4( skinMatrix * vec4( objectTangent, 0.0 ) ).xyz;
	#endif
#endif`,jO=`float specularStrength;
#ifdef USE_SPECULARMAP
	vec4 texelSpecular = texture2D( specularMap, vSpecularMapUv );
	specularStrength = texelSpecular.r;
#else
	specularStrength = 1.0;
#endif`,WO=`#ifdef USE_SPECULARMAP
	uniform sampler2D specularMap;
#endif`,$O=`#if defined( TONE_MAPPING )
	gl_FragColor.rgb = toneMapping( gl_FragColor.rgb );
#endif`,qO=`#ifndef saturate
#define saturate( a ) clamp( a, 0.0, 1.0 )
#endif
uniform float toneMappingExposure;
vec3 LinearToneMapping( vec3 color ) {
	return saturate( toneMappingExposure * color );
}
vec3 ReinhardToneMapping( vec3 color ) {
	color *= toneMappingExposure;
	return saturate( color / ( vec3( 1.0 ) + color ) );
}
vec3 CineonToneMapping( vec3 color ) {
	color *= toneMappingExposure;
	color = max( vec3( 0.0 ), color - 0.004 );
	return pow( ( color * ( 6.2 * color + 0.5 ) ) / ( color * ( 6.2 * color + 1.7 ) + 0.06 ), vec3( 2.2 ) );
}
vec3 RRTAndODTFit( vec3 v ) {
	vec3 a = v * ( v + 0.0245786 ) - 0.000090537;
	vec3 b = v * ( 0.983729 * v + 0.4329510 ) + 0.238081;
	return a / b;
}
vec3 ACESFilmicToneMapping( vec3 color ) {
	const mat3 ACESInputMat = mat3(
		vec3( 0.59719, 0.07600, 0.02840 ),		vec3( 0.35458, 0.90834, 0.13383 ),
		vec3( 0.04823, 0.01566, 0.83777 )
	);
	const mat3 ACESOutputMat = mat3(
		vec3(  1.60475, -0.10208, -0.00327 ),		vec3( -0.53108,  1.10813, -0.07276 ),
		vec3( -0.07367, -0.00605,  1.07602 )
	);
	color *= toneMappingExposure / 0.6;
	color = ACESInputMat * color;
	color = RRTAndODTFit( color );
	color = ACESOutputMat * color;
	return saturate( color );
}
const mat3 LINEAR_REC2020_TO_LINEAR_SRGB = mat3(
	vec3( 1.6605, - 0.1246, - 0.0182 ),
	vec3( - 0.5876, 1.1329, - 0.1006 ),
	vec3( - 0.0728, - 0.0083, 1.1187 )
);
const mat3 LINEAR_SRGB_TO_LINEAR_REC2020 = mat3(
	vec3( 0.6274, 0.0691, 0.0164 ),
	vec3( 0.3293, 0.9195, 0.0880 ),
	vec3( 0.0433, 0.0113, 0.8956 )
);
vec3 agxDefaultContrastApprox( vec3 x ) {
	vec3 x2 = x * x;
	vec3 x4 = x2 * x2;
	return + 15.5 * x4 * x2
		- 40.14 * x4 * x
		+ 31.96 * x4
		- 6.868 * x2 * x
		+ 0.4298 * x2
		+ 0.1191 * x
		- 0.00232;
}
vec3 AgXToneMapping( vec3 color ) {
	const mat3 AgXInsetMatrix = mat3(
		vec3( 0.856627153315983, 0.137318972929847, 0.11189821299995 ),
		vec3( 0.0951212405381588, 0.761241990602591, 0.0767994186031903 ),
		vec3( 0.0482516061458583, 0.101439036467562, 0.811302368396859 )
	);
	const mat3 AgXOutsetMatrix = mat3(
		vec3( 1.1271005818144368, - 0.1413297634984383, - 0.14132976349843826 ),
		vec3( - 0.11060664309660323, 1.157823702216272, - 0.11060664309660294 ),
		vec3( - 0.016493938717834573, - 0.016493938717834257, 1.2519364065950405 )
	);
	const float AgxMinEv = - 12.47393;	const float AgxMaxEv = 4.026069;
	color *= toneMappingExposure;
	color = LINEAR_SRGB_TO_LINEAR_REC2020 * color;
	color = AgXInsetMatrix * color;
	color = max( color, 1e-10 );	color = log2( color );
	color = ( color - AgxMinEv ) / ( AgxMaxEv - AgxMinEv );
	color = clamp( color, 0.0, 1.0 );
	color = agxDefaultContrastApprox( color );
	color = AgXOutsetMatrix * color;
	color = pow( max( vec3( 0.0 ), color ), vec3( 2.2 ) );
	color = LINEAR_REC2020_TO_LINEAR_SRGB * color;
	color = clamp( color, 0.0, 1.0 );
	return color;
}
vec3 NeutralToneMapping( vec3 color ) {
	const float StartCompression = 0.8 - 0.04;
	const float Desaturation = 0.15;
	color *= toneMappingExposure;
	float x = min( color.r, min( color.g, color.b ) );
	float offset = x < 0.08 ? x - 6.25 * x * x : 0.04;
	color -= offset;
	float peak = max( color.r, max( color.g, color.b ) );
	if ( peak < StartCompression ) return color;
	float d = 1. - StartCompression;
	float newPeak = 1. - d * d / ( peak + d - StartCompression );
	color *= newPeak / peak;
	float g = 1. - 1. / ( Desaturation * ( peak - newPeak ) + 1. );
	return mix( color, vec3( newPeak ), g );
}
vec3 CustomToneMapping( vec3 color ) { return color; }`,XO=`#ifdef USE_TRANSMISSION
	material.transmission = transmission;
	material.transmissionAlpha = 1.0;
	material.thickness = thickness;
	material.attenuationDistance = attenuationDistance;
	material.attenuationColor = attenuationColor;
	#ifdef USE_TRANSMISSIONMAP
		material.transmission *= texture2D( transmissionMap, vTransmissionMapUv ).r;
	#endif
	#ifdef USE_THICKNESSMAP
		material.thickness *= texture2D( thicknessMap, vThicknessMapUv ).g;
	#endif
	vec3 pos = vWorldPosition;
	vec3 v = normalize( cameraPosition - pos );
	vec3 n = inverseTransformDirection( normal, viewMatrix );
	vec4 transmitted = getIBLVolumeRefraction(
		n, v, material.roughness, material.diffuseContribution, material.specularColorBlended, material.specularF90,
		pos, modelMatrix, viewMatrix, projectionMatrix, material.dispersion, material.ior, material.thickness,
		material.attenuationColor, material.attenuationDistance );
	material.transmissionAlpha = mix( material.transmissionAlpha, transmitted.a, material.transmission );
	totalDiffuse = mix( totalDiffuse, transmitted.rgb, material.transmission );
#endif`,YO=`#ifdef USE_TRANSMISSION
	uniform float transmission;
	uniform float thickness;
	uniform float attenuationDistance;
	uniform vec3 attenuationColor;
	#ifdef USE_TRANSMISSIONMAP
		uniform sampler2D transmissionMap;
	#endif
	#ifdef USE_THICKNESSMAP
		uniform sampler2D thicknessMap;
	#endif
	uniform vec2 transmissionSamplerSize;
	uniform sampler2D transmissionSamplerMap;
	uniform mat4 modelMatrix;
	uniform mat4 projectionMatrix;
	varying vec3 vWorldPosition;
	float w0( float a ) {
		return ( 1.0 / 6.0 ) * ( a * ( a * ( - a + 3.0 ) - 3.0 ) + 1.0 );
	}
	float w1( float a ) {
		return ( 1.0 / 6.0 ) * ( a *  a * ( 3.0 * a - 6.0 ) + 4.0 );
	}
	float w2( float a ){
		return ( 1.0 / 6.0 ) * ( a * ( a * ( - 3.0 * a + 3.0 ) + 3.0 ) + 1.0 );
	}
	float w3( float a ) {
		return ( 1.0 / 6.0 ) * ( a * a * a );
	}
	float g0( float a ) {
		return w0( a ) + w1( a );
	}
	float g1( float a ) {
		return w2( a ) + w3( a );
	}
	float h0( float a ) {
		return - 1.0 + w1( a ) / ( w0( a ) + w1( a ) );
	}
	float h1( float a ) {
		return 1.0 + w3( a ) / ( w2( a ) + w3( a ) );
	}
	vec4 bicubic( sampler2D tex, vec2 uv, vec4 texelSize, float lod ) {
		uv = uv * texelSize.zw + 0.5;
		vec2 iuv = floor( uv );
		vec2 fuv = fract( uv );
		float g0x = g0( fuv.x );
		float g1x = g1( fuv.x );
		float h0x = h0( fuv.x );
		float h1x = h1( fuv.x );
		float h0y = h0( fuv.y );
		float h1y = h1( fuv.y );
		vec2 p0 = ( vec2( iuv.x + h0x, iuv.y + h0y ) - 0.5 ) * texelSize.xy;
		vec2 p1 = ( vec2( iuv.x + h1x, iuv.y + h0y ) - 0.5 ) * texelSize.xy;
		vec2 p2 = ( vec2( iuv.x + h0x, iuv.y + h1y ) - 0.5 ) * texelSize.xy;
		vec2 p3 = ( vec2( iuv.x + h1x, iuv.y + h1y ) - 0.5 ) * texelSize.xy;
		return g0( fuv.y ) * ( g0x * textureLod( tex, p0, lod ) + g1x * textureLod( tex, p1, lod ) ) +
			g1( fuv.y ) * ( g0x * textureLod( tex, p2, lod ) + g1x * textureLod( tex, p3, lod ) );
	}
	vec4 textureBicubic( sampler2D sampler, vec2 uv, float lod ) {
		vec2 fLodSize = vec2( textureSize( sampler, int( lod ) ) );
		vec2 cLodSize = vec2( textureSize( sampler, int( lod + 1.0 ) ) );
		vec2 fLodSizeInv = 1.0 / fLodSize;
		vec2 cLodSizeInv = 1.0 / cLodSize;
		vec4 fSample = bicubic( sampler, uv, vec4( fLodSizeInv, fLodSize ), floor( lod ) );
		vec4 cSample = bicubic( sampler, uv, vec4( cLodSizeInv, cLodSize ), ceil( lod ) );
		return mix( fSample, cSample, fract( lod ) );
	}
	vec3 getVolumeTransmissionRay( const in vec3 n, const in vec3 v, const in float thickness, const in float ior, const in mat4 modelMatrix ) {
		vec3 refractionVector = refract( - v, normalize( n ), 1.0 / ior );
		vec3 modelScale;
		modelScale.x = length( vec3( modelMatrix[ 0 ].xyz ) );
		modelScale.y = length( vec3( modelMatrix[ 1 ].xyz ) );
		modelScale.z = length( vec3( modelMatrix[ 2 ].xyz ) );
		return normalize( refractionVector ) * thickness * modelScale;
	}
	float applyIorToRoughness( const in float roughness, const in float ior ) {
		return roughness * clamp( ior * 2.0 - 2.0, 0.0, 1.0 );
	}
	vec4 getTransmissionSample( const in vec2 fragCoord, const in float roughness, const in float ior ) {
		float lod = log2( transmissionSamplerSize.x ) * applyIorToRoughness( roughness, ior );
		return textureBicubic( transmissionSamplerMap, fragCoord.xy, lod );
	}
	vec3 volumeAttenuation( const in float transmissionDistance, const in vec3 attenuationColor, const in float attenuationDistance ) {
		if ( isinf( attenuationDistance ) ) {
			return vec3( 1.0 );
		} else {
			vec3 attenuationCoefficient = -log( attenuationColor ) / attenuationDistance;
			vec3 transmittance = exp( - attenuationCoefficient * transmissionDistance );			return transmittance;
		}
	}
	vec4 getIBLVolumeRefraction( const in vec3 n, const in vec3 v, const in float roughness, const in vec3 diffuseColor,
		const in vec3 specularColor, const in float specularF90, const in vec3 position, const in mat4 modelMatrix,
		const in mat4 viewMatrix, const in mat4 projMatrix, const in float dispersion, const in float ior, const in float thickness,
		const in vec3 attenuationColor, const in float attenuationDistance ) {
		vec4 transmittedLight;
		vec3 transmittance;
		#ifdef USE_DISPERSION
			float halfSpread = ( ior - 1.0 ) * 0.025 * dispersion;
			vec3 iors = vec3( ior - halfSpread, ior, ior + halfSpread );
			for ( int i = 0; i < 3; i ++ ) {
				vec3 transmissionRay = getVolumeTransmissionRay( n, v, thickness, iors[ i ], modelMatrix );
				vec3 refractedRayExit = position + transmissionRay;
				vec4 ndcPos = projMatrix * viewMatrix * vec4( refractedRayExit, 1.0 );
				vec2 refractionCoords = ndcPos.xy / ndcPos.w;
				refractionCoords += 1.0;
				refractionCoords /= 2.0;
				vec4 transmissionSample = getTransmissionSample( refractionCoords, roughness, iors[ i ] );
				transmittedLight[ i ] = transmissionSample[ i ];
				transmittedLight.a += transmissionSample.a;
				transmittance[ i ] = diffuseColor[ i ] * volumeAttenuation( length( transmissionRay ), attenuationColor, attenuationDistance )[ i ];
			}
			transmittedLight.a /= 3.0;
		#else
			vec3 transmissionRay = getVolumeTransmissionRay( n, v, thickness, ior, modelMatrix );
			vec3 refractedRayExit = position + transmissionRay;
			vec4 ndcPos = projMatrix * viewMatrix * vec4( refractedRayExit, 1.0 );
			vec2 refractionCoords = ndcPos.xy / ndcPos.w;
			refractionCoords += 1.0;
			refractionCoords /= 2.0;
			transmittedLight = getTransmissionSample( refractionCoords, roughness, ior );
			transmittance = diffuseColor * volumeAttenuation( length( transmissionRay ), attenuationColor, attenuationDistance );
		#endif
		vec3 attenuatedColor = transmittance * transmittedLight.rgb;
		vec3 F = EnvironmentBRDF( n, v, specularColor, specularF90, roughness );
		float transmittanceFactor = ( transmittance.r + transmittance.g + transmittance.b ) / 3.0;
		return vec4( ( 1.0 - F ) * attenuatedColor, 1.0 - ( 1.0 - transmittedLight.a ) * transmittanceFactor );
	}
#endif`,ZO=`#if defined( USE_UV ) || defined( USE_ANISOTROPY )
	varying vec2 vUv;
#endif
#ifdef USE_MAP
	varying vec2 vMapUv;
#endif
#ifdef USE_ALPHAMAP
	varying vec2 vAlphaMapUv;
#endif
#ifdef USE_LIGHTMAP
	varying vec2 vLightMapUv;
#endif
#ifdef USE_AOMAP
	varying vec2 vAoMapUv;
#endif
#ifdef USE_BUMPMAP
	varying vec2 vBumpMapUv;
#endif
#ifdef USE_NORMALMAP
	varying vec2 vNormalMapUv;
#endif
#ifdef USE_EMISSIVEMAP
	varying vec2 vEmissiveMapUv;
#endif
#ifdef USE_METALNESSMAP
	varying vec2 vMetalnessMapUv;
#endif
#ifdef USE_ROUGHNESSMAP
	varying vec2 vRoughnessMapUv;
#endif
#ifdef USE_ANISOTROPYMAP
	varying vec2 vAnisotropyMapUv;
#endif
#ifdef USE_CLEARCOATMAP
	varying vec2 vClearcoatMapUv;
#endif
#ifdef USE_CLEARCOAT_NORMALMAP
	varying vec2 vClearcoatNormalMapUv;
#endif
#ifdef USE_CLEARCOAT_ROUGHNESSMAP
	varying vec2 vClearcoatRoughnessMapUv;
#endif
#ifdef USE_IRIDESCENCEMAP
	varying vec2 vIridescenceMapUv;
#endif
#ifdef USE_IRIDESCENCE_THICKNESSMAP
	varying vec2 vIridescenceThicknessMapUv;
#endif
#ifdef USE_SHEEN_COLORMAP
	varying vec2 vSheenColorMapUv;
#endif
#ifdef USE_SHEEN_ROUGHNESSMAP
	varying vec2 vSheenRoughnessMapUv;
#endif
#ifdef USE_SPECULARMAP
	varying vec2 vSpecularMapUv;
#endif
#ifdef USE_SPECULAR_COLORMAP
	varying vec2 vSpecularColorMapUv;
#endif
#ifdef USE_SPECULAR_INTENSITYMAP
	varying vec2 vSpecularIntensityMapUv;
#endif
#ifdef USE_TRANSMISSIONMAP
	uniform mat3 transmissionMapTransform;
	varying vec2 vTransmissionMapUv;
#endif
#ifdef USE_THICKNESSMAP
	uniform mat3 thicknessMapTransform;
	varying vec2 vThicknessMapUv;
#endif`,JO=`#if defined( USE_UV ) || defined( USE_ANISOTROPY )
	varying vec2 vUv;
#endif
#ifdef USE_MAP
	uniform mat3 mapTransform;
	varying vec2 vMapUv;
#endif
#ifdef USE_ALPHAMAP
	uniform mat3 alphaMapTransform;
	varying vec2 vAlphaMapUv;
#endif
#ifdef USE_LIGHTMAP
	uniform mat3 lightMapTransform;
	varying vec2 vLightMapUv;
#endif
#ifdef USE_AOMAP
	uniform mat3 aoMapTransform;
	varying vec2 vAoMapUv;
#endif
#ifdef USE_BUMPMAP
	uniform mat3 bumpMapTransform;
	varying vec2 vBumpMapUv;
#endif
#ifdef USE_NORMALMAP
	uniform mat3 normalMapTransform;
	varying vec2 vNormalMapUv;
#endif
#ifdef USE_DISPLACEMENTMAP
	uniform mat3 displacementMapTransform;
	varying vec2 vDisplacementMapUv;
#endif
#ifdef USE_EMISSIVEMAP
	uniform mat3 emissiveMapTransform;
	varying vec2 vEmissiveMapUv;
#endif
#ifdef USE_METALNESSMAP
	uniform mat3 metalnessMapTransform;
	varying vec2 vMetalnessMapUv;
#endif
#ifdef USE_ROUGHNESSMAP
	uniform mat3 roughnessMapTransform;
	varying vec2 vRoughnessMapUv;
#endif
#ifdef USE_ANISOTROPYMAP
	uniform mat3 anisotropyMapTransform;
	varying vec2 vAnisotropyMapUv;
#endif
#ifdef USE_CLEARCOATMAP
	uniform mat3 clearcoatMapTransform;
	varying vec2 vClearcoatMapUv;
#endif
#ifdef USE_CLEARCOAT_NORMALMAP
	uniform mat3 clearcoatNormalMapTransform;
	varying vec2 vClearcoatNormalMapUv;
#endif
#ifdef USE_CLEARCOAT_ROUGHNESSMAP
	uniform mat3 clearcoatRoughnessMapTransform;
	varying vec2 vClearcoatRoughnessMapUv;
#endif
#ifdef USE_SHEEN_COLORMAP
	uniform mat3 sheenColorMapTransform;
	varying vec2 vSheenColorMapUv;
#endif
#ifdef USE_SHEEN_ROUGHNESSMAP
	uniform mat3 sheenRoughnessMapTransform;
	varying vec2 vSheenRoughnessMapUv;
#endif
#ifdef USE_IRIDESCENCEMAP
	uniform mat3 iridescenceMapTransform;
	varying vec2 vIridescenceMapUv;
#endif
#ifdef USE_IRIDESCENCE_THICKNESSMAP
	uniform mat3 iridescenceThicknessMapTransform;
	varying vec2 vIridescenceThicknessMapUv;
#endif
#ifdef USE_SPECULARMAP
	uniform mat3 specularMapTransform;
	varying vec2 vSpecularMapUv;
#endif
#ifdef USE_SPECULAR_COLORMAP
	uniform mat3 specularColorMapTransform;
	varying vec2 vSpecularColorMapUv;
#endif
#ifdef USE_SPECULAR_INTENSITYMAP
	uniform mat3 specularIntensityMapTransform;
	varying vec2 vSpecularIntensityMapUv;
#endif
#ifdef USE_TRANSMISSIONMAP
	uniform mat3 transmissionMapTransform;
	varying vec2 vTransmissionMapUv;
#endif
#ifdef USE_THICKNESSMAP
	uniform mat3 thicknessMapTransform;
	varying vec2 vThicknessMapUv;
#endif`,KO=`#if defined( USE_UV ) || defined( USE_ANISOTROPY )
	vUv = vec3( uv, 1 ).xy;
#endif
#ifdef USE_MAP
	vMapUv = ( mapTransform * vec3( MAP_UV, 1 ) ).xy;
#endif
#ifdef USE_ALPHAMAP
	vAlphaMapUv = ( alphaMapTransform * vec3( ALPHAMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_LIGHTMAP
	vLightMapUv = ( lightMapTransform * vec3( LIGHTMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_AOMAP
	vAoMapUv = ( aoMapTransform * vec3( AOMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_BUMPMAP
	vBumpMapUv = ( bumpMapTransform * vec3( BUMPMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_NORMALMAP
	vNormalMapUv = ( normalMapTransform * vec3( NORMALMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_DISPLACEMENTMAP
	vDisplacementMapUv = ( displacementMapTransform * vec3( DISPLACEMENTMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_EMISSIVEMAP
	vEmissiveMapUv = ( emissiveMapTransform * vec3( EMISSIVEMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_METALNESSMAP
	vMetalnessMapUv = ( metalnessMapTransform * vec3( METALNESSMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_ROUGHNESSMAP
	vRoughnessMapUv = ( roughnessMapTransform * vec3( ROUGHNESSMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_ANISOTROPYMAP
	vAnisotropyMapUv = ( anisotropyMapTransform * vec3( ANISOTROPYMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_CLEARCOATMAP
	vClearcoatMapUv = ( clearcoatMapTransform * vec3( CLEARCOATMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_CLEARCOAT_NORMALMAP
	vClearcoatNormalMapUv = ( clearcoatNormalMapTransform * vec3( CLEARCOAT_NORMALMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_CLEARCOAT_ROUGHNESSMAP
	vClearcoatRoughnessMapUv = ( clearcoatRoughnessMapTransform * vec3( CLEARCOAT_ROUGHNESSMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_IRIDESCENCEMAP
	vIridescenceMapUv = ( iridescenceMapTransform * vec3( IRIDESCENCEMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_IRIDESCENCE_THICKNESSMAP
	vIridescenceThicknessMapUv = ( iridescenceThicknessMapTransform * vec3( IRIDESCENCE_THICKNESSMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_SHEEN_COLORMAP
	vSheenColorMapUv = ( sheenColorMapTransform * vec3( SHEEN_COLORMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_SHEEN_ROUGHNESSMAP
	vSheenRoughnessMapUv = ( sheenRoughnessMapTransform * vec3( SHEEN_ROUGHNESSMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_SPECULARMAP
	vSpecularMapUv = ( specularMapTransform * vec3( SPECULARMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_SPECULAR_COLORMAP
	vSpecularColorMapUv = ( specularColorMapTransform * vec3( SPECULAR_COLORMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_SPECULAR_INTENSITYMAP
	vSpecularIntensityMapUv = ( specularIntensityMapTransform * vec3( SPECULAR_INTENSITYMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_TRANSMISSIONMAP
	vTransmissionMapUv = ( transmissionMapTransform * vec3( TRANSMISSIONMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_THICKNESSMAP
	vThicknessMapUv = ( thicknessMapTransform * vec3( THICKNESSMAP_UV, 1 ) ).xy;
#endif`,QO=`#if defined( USE_ENVMAP ) || defined( DISTANCE ) || defined ( USE_SHADOWMAP ) || defined ( USE_TRANSMISSION ) || NUM_SPOT_LIGHT_COORDS > 0
	vec4 worldPosition = vec4( transformed, 1.0 );
	#ifdef USE_BATCHING
		worldPosition = batchingMatrix * worldPosition;
	#endif
	#ifdef USE_INSTANCING
		worldPosition = instanceMatrix * worldPosition;
	#endif
	worldPosition = modelMatrix * worldPosition;
#endif`,eF=`varying vec2 vUv;
uniform mat3 uvTransform;
void main() {
	vUv = ( uvTransform * vec3( uv, 1 ) ).xy;
	gl_Position = vec4( position.xy, 1.0, 1.0 );
}`,tF=`uniform sampler2D t2D;
uniform float backgroundIntensity;
varying vec2 vUv;
void main() {
	vec4 texColor = texture2D( t2D, vUv );
	#ifdef DECODE_VIDEO_TEXTURE
		texColor = vec4( mix( pow( texColor.rgb * 0.9478672986 + vec3( 0.0521327014 ), vec3( 2.4 ) ), texColor.rgb * 0.0773993808, vec3( lessThanEqual( texColor.rgb, vec3( 0.04045 ) ) ) ), texColor.w );
	#endif
	texColor.rgb *= backgroundIntensity;
	gl_FragColor = texColor;
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
}`,nF=`varying vec3 vWorldDirection;
#include <common>
void main() {
	vWorldDirection = transformDirection( position, modelMatrix );
	#include <begin_vertex>
	#include <project_vertex>
	gl_Position.z = gl_Position.w;
}`,iF=`#ifdef ENVMAP_TYPE_CUBE
	uniform samplerCube envMap;
#elif defined( ENVMAP_TYPE_CUBE_UV )
	uniform sampler2D envMap;
#endif
uniform float backgroundBlurriness;
uniform float backgroundIntensity;
uniform mat3 backgroundRotation;
varying vec3 vWorldDirection;
#include <cube_uv_reflection_fragment>
void main() {
	#ifdef ENVMAP_TYPE_CUBE
		vec4 texColor = textureCube( envMap, backgroundRotation * vWorldDirection );
	#elif defined( ENVMAP_TYPE_CUBE_UV )
		vec4 texColor = textureCubeUV( envMap, backgroundRotation * vWorldDirection, backgroundBlurriness );
	#else
		vec4 texColor = vec4( 0.0, 0.0, 0.0, 1.0 );
	#endif
	texColor.rgb *= backgroundIntensity;
	gl_FragColor = texColor;
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
}`,rF=`varying vec3 vWorldDirection;
#include <common>
void main() {
	vWorldDirection = transformDirection( position, modelMatrix );
	#include <begin_vertex>
	#include <project_vertex>
	gl_Position.z = gl_Position.w;
}`,sF=`uniform samplerCube tCube;
uniform float tFlip;
uniform float opacity;
varying vec3 vWorldDirection;
void main() {
	vec4 texColor = textureCube( tCube, vec3( tFlip * vWorldDirection.x, vWorldDirection.yz ) );
	gl_FragColor = texColor;
	gl_FragColor.a *= opacity;
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
}`,oF=`#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <displacementmap_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
varying vec2 vHighPrecisionZW;
void main() {
	#include <uv_vertex>
	#include <batching_vertex>
	#include <skinbase_vertex>
	#include <morphinstance_vertex>
	#ifdef USE_DISPLACEMENTMAP
		#include <beginnormal_vertex>
		#include <morphnormal_vertex>
		#include <skinnormal_vertex>
	#endif
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <displacementmap_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	vHighPrecisionZW = gl_Position.zw;
}`,aF=`#if DEPTH_PACKING == 3200
	uniform float opacity;
#endif
#include <common>
#include <packing>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
varying vec2 vHighPrecisionZW;
void main() {
	vec4 diffuseColor = vec4( 1.0 );
	#include <clipping_planes_fragment>
	#if DEPTH_PACKING == 3200
		diffuseColor.a = opacity;
	#endif
	#include <map_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	#include <logdepthbuf_fragment>
	#ifdef USE_REVERSED_DEPTH_BUFFER
		float fragCoordZ = vHighPrecisionZW[ 0 ] / vHighPrecisionZW[ 1 ];
	#else
		float fragCoordZ = 0.5 * vHighPrecisionZW[ 0 ] / vHighPrecisionZW[ 1 ] + 0.5;
	#endif
	#if DEPTH_PACKING == 3200
		gl_FragColor = vec4( vec3( 1.0 - fragCoordZ ), opacity );
	#elif DEPTH_PACKING == 3201
		gl_FragColor = packDepthToRGBA( fragCoordZ );
	#elif DEPTH_PACKING == 3202
		gl_FragColor = vec4( packDepthToRGB( fragCoordZ ), 1.0 );
	#elif DEPTH_PACKING == 3203
		gl_FragColor = vec4( packDepthToRG( fragCoordZ ), 0.0, 1.0 );
	#endif
}`,cF=`#define DISTANCE
varying vec3 vWorldPosition;
#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <displacementmap_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	#include <batching_vertex>
	#include <skinbase_vertex>
	#include <morphinstance_vertex>
	#ifdef USE_DISPLACEMENTMAP
		#include <beginnormal_vertex>
		#include <morphnormal_vertex>
		#include <skinnormal_vertex>
	#endif
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <displacementmap_vertex>
	#include <project_vertex>
	#include <worldpos_vertex>
	#include <clipping_planes_vertex>
	vWorldPosition = worldPosition.xyz;
}`,lF=`#define DISTANCE
uniform vec3 referencePosition;
uniform float nearDistance;
uniform float farDistance;
varying vec3 vWorldPosition;
#include <common>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <clipping_planes_pars_fragment>
void main () {
	vec4 diffuseColor = vec4( 1.0 );
	#include <clipping_planes_fragment>
	#include <map_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	float dist = length( vWorldPosition - referencePosition );
	dist = ( dist - nearDistance ) / ( farDistance - nearDistance );
	dist = saturate( dist );
	gl_FragColor = vec4( dist, 0.0, 0.0, 1.0 );
}`,uF=`varying vec3 vWorldDirection;
#include <common>
void main() {
	vWorldDirection = transformDirection( position, modelMatrix );
	#include <begin_vertex>
	#include <project_vertex>
}`,dF=`uniform sampler2D tEquirect;
varying vec3 vWorldDirection;
#include <common>
void main() {
	vec3 direction = normalize( vWorldDirection );
	vec2 sampleUV = equirectUv( direction );
	gl_FragColor = texture2D( tEquirect, sampleUV );
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
}`,fF=`uniform float scale;
attribute float lineDistance;
varying float vLineDistance;
#include <common>
#include <uv_pars_vertex>
#include <color_pars_vertex>
#include <fog_pars_vertex>
#include <morphtarget_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	vLineDistance = scale * lineDistance;
	#include <uv_vertex>
	#include <color_vertex>
	#include <morphinstance_vertex>
	#include <morphcolor_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	#include <fog_vertex>
}`,hF=`uniform vec3 diffuse;
uniform float opacity;
uniform float dashSize;
uniform float totalSize;
varying float vLineDistance;
#include <common>
#include <color_pars_fragment>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <fog_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	vec4 diffuseColor = vec4( diffuse, opacity );
	#include <clipping_planes_fragment>
	if ( mod( vLineDistance, totalSize ) > dashSize ) {
		discard;
	}
	vec3 outgoingLight = vec3( 0.0 );
	#include <logdepthbuf_fragment>
	#include <map_fragment>
	#include <color_fragment>
	outgoingLight = diffuseColor.rgb;
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
	#include <premultiplied_alpha_fragment>
}`,pF=`#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <envmap_pars_vertex>
#include <color_pars_vertex>
#include <fog_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	#include <color_vertex>
	#include <morphinstance_vertex>
	#include <morphcolor_vertex>
	#include <batching_vertex>
	#if defined ( USE_ENVMAP ) || defined ( USE_SKINNING )
		#include <beginnormal_vertex>
		#include <morphnormal_vertex>
		#include <skinbase_vertex>
		#include <skinnormal_vertex>
		#include <defaultnormal_vertex>
	#endif
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	#include <worldpos_vertex>
	#include <envmap_vertex>
	#include <fog_vertex>
}`,mF=`uniform vec3 diffuse;
uniform float opacity;
#ifndef FLAT_SHADED
	varying vec3 vNormal;
#endif
#include <common>
#include <dithering_pars_fragment>
#include <color_pars_fragment>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <aomap_pars_fragment>
#include <lightmap_pars_fragment>
#include <envmap_common_pars_fragment>
#include <envmap_pars_fragment>
#include <fog_pars_fragment>
#include <specularmap_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	vec4 diffuseColor = vec4( diffuse, opacity );
	#include <clipping_planes_fragment>
	#include <logdepthbuf_fragment>
	#include <map_fragment>
	#include <color_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	#include <specularmap_fragment>
	ReflectedLight reflectedLight = ReflectedLight( vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ) );
	#ifdef USE_LIGHTMAP
		vec4 lightMapTexel = texture2D( lightMap, vLightMapUv );
		reflectedLight.indirectDiffuse += lightMapTexel.rgb * lightMapIntensity * RECIPROCAL_PI;
	#else
		reflectedLight.indirectDiffuse += vec3( 1.0 );
	#endif
	#include <aomap_fragment>
	reflectedLight.indirectDiffuse *= diffuseColor.rgb;
	vec3 outgoingLight = reflectedLight.indirectDiffuse;
	#include <envmap_fragment>
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
	#include <premultiplied_alpha_fragment>
	#include <dithering_fragment>
}`,gF=`#define LAMBERT
varying vec3 vViewPosition;
#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <displacementmap_pars_vertex>
#include <envmap_pars_vertex>
#include <color_pars_vertex>
#include <fog_pars_vertex>
#include <normal_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <shadowmap_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	#include <color_vertex>
	#include <morphinstance_vertex>
	#include <morphcolor_vertex>
	#include <batching_vertex>
	#include <beginnormal_vertex>
	#include <morphnormal_vertex>
	#include <skinbase_vertex>
	#include <skinnormal_vertex>
	#include <defaultnormal_vertex>
	#include <normal_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <displacementmap_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	vViewPosition = - mvPosition.xyz;
	#include <worldpos_vertex>
	#include <envmap_vertex>
	#include <shadowmap_vertex>
	#include <fog_vertex>
}`,vF=`#define LAMBERT
uniform vec3 diffuse;
uniform vec3 emissive;
uniform float opacity;
#include <common>
#include <dithering_pars_fragment>
#include <color_pars_fragment>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <aomap_pars_fragment>
#include <lightmap_pars_fragment>
#include <emissivemap_pars_fragment>
#include <cube_uv_reflection_fragment>
#include <envmap_common_pars_fragment>
#include <envmap_pars_fragment>
#include <envmap_physical_pars_fragment>
#include <fog_pars_fragment>
#include <bsdfs>
#include <lights_pars_begin>
#include <normal_pars_fragment>
#include <lights_lambert_pars_fragment>
#include <shadowmap_pars_fragment>
#include <bumpmap_pars_fragment>
#include <normalmap_pars_fragment>
#include <specularmap_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	vec4 diffuseColor = vec4( diffuse, opacity );
	#include <clipping_planes_fragment>
	ReflectedLight reflectedLight = ReflectedLight( vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ) );
	vec3 totalEmissiveRadiance = emissive;
	#include <logdepthbuf_fragment>
	#include <map_fragment>
	#include <color_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	#include <specularmap_fragment>
	#include <normal_fragment_begin>
	#include <normal_fragment_maps>
	#include <emissivemap_fragment>
	#include <lights_lambert_fragment>
	#include <lights_fragment_begin>
	#include <lights_fragment_maps>
	#include <lights_fragment_end>
	#include <aomap_fragment>
	vec3 outgoingLight = reflectedLight.directDiffuse + reflectedLight.indirectDiffuse + totalEmissiveRadiance;
	#include <envmap_fragment>
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
	#include <premultiplied_alpha_fragment>
	#include <dithering_fragment>
}`,yF=`#define MATCAP
varying vec3 vViewPosition;
#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <color_pars_vertex>
#include <displacementmap_pars_vertex>
#include <fog_pars_vertex>
#include <normal_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	#include <color_vertex>
	#include <morphinstance_vertex>
	#include <morphcolor_vertex>
	#include <batching_vertex>
	#include <beginnormal_vertex>
	#include <morphnormal_vertex>
	#include <skinbase_vertex>
	#include <skinnormal_vertex>
	#include <defaultnormal_vertex>
	#include <normal_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <displacementmap_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	#include <fog_vertex>
	vViewPosition = - mvPosition.xyz;
}`,_F=`#define MATCAP
uniform vec3 diffuse;
uniform float opacity;
uniform sampler2D matcap;
varying vec3 vViewPosition;
#include <common>
#include <dithering_pars_fragment>
#include <color_pars_fragment>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <fog_pars_fragment>
#include <normal_pars_fragment>
#include <bumpmap_pars_fragment>
#include <normalmap_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	vec4 diffuseColor = vec4( diffuse, opacity );
	#include <clipping_planes_fragment>
	#include <logdepthbuf_fragment>
	#include <map_fragment>
	#include <color_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	#include <normal_fragment_begin>
	#include <normal_fragment_maps>
	vec3 viewDir = normalize( vViewPosition );
	vec3 x = normalize( vec3( viewDir.z, 0.0, - viewDir.x ) );
	vec3 y = cross( viewDir, x );
	vec2 uv = vec2( dot( x, normal ), dot( y, normal ) ) * 0.495 + 0.5;
	#ifdef USE_MATCAP
		vec4 matcapColor = texture2D( matcap, uv );
	#else
		vec4 matcapColor = vec4( vec3( mix( 0.2, 0.8, uv.y ) ), 1.0 );
	#endif
	vec3 outgoingLight = diffuseColor.rgb * matcapColor.rgb;
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
	#include <premultiplied_alpha_fragment>
	#include <dithering_fragment>
}`,xF=`#define NORMAL
#if defined( FLAT_SHADED ) || defined( USE_BUMPMAP ) || defined( USE_NORMALMAP_TANGENTSPACE )
	varying vec3 vViewPosition;
#endif
#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <displacementmap_pars_vertex>
#include <normal_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	#include <batching_vertex>
	#include <beginnormal_vertex>
	#include <morphinstance_vertex>
	#include <morphnormal_vertex>
	#include <skinbase_vertex>
	#include <skinnormal_vertex>
	#include <defaultnormal_vertex>
	#include <normal_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <displacementmap_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
#if defined( FLAT_SHADED ) || defined( USE_BUMPMAP ) || defined( USE_NORMALMAP_TANGENTSPACE )
	vViewPosition = - mvPosition.xyz;
#endif
}`,MF=`#define NORMAL
uniform float opacity;
#if defined( FLAT_SHADED ) || defined( USE_BUMPMAP ) || defined( USE_NORMALMAP_TANGENTSPACE )
	varying vec3 vViewPosition;
#endif
#include <uv_pars_fragment>
#include <normal_pars_fragment>
#include <bumpmap_pars_fragment>
#include <normalmap_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	vec4 diffuseColor = vec4( 0.0, 0.0, 0.0, opacity );
	#include <clipping_planes_fragment>
	#include <logdepthbuf_fragment>
	#include <normal_fragment_begin>
	#include <normal_fragment_maps>
	gl_FragColor = vec4( normalize( normal ) * 0.5 + 0.5, diffuseColor.a );
	#ifdef OPAQUE
		gl_FragColor.a = 1.0;
	#endif
}`,bF=`#define PHONG
varying vec3 vViewPosition;
#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <displacementmap_pars_vertex>
#include <envmap_pars_vertex>
#include <color_pars_vertex>
#include <fog_pars_vertex>
#include <normal_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <shadowmap_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	#include <color_vertex>
	#include <morphcolor_vertex>
	#include <batching_vertex>
	#include <beginnormal_vertex>
	#include <morphinstance_vertex>
	#include <morphnormal_vertex>
	#include <skinbase_vertex>
	#include <skinnormal_vertex>
	#include <defaultnormal_vertex>
	#include <normal_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <displacementmap_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	vViewPosition = - mvPosition.xyz;
	#include <worldpos_vertex>
	#include <envmap_vertex>
	#include <shadowmap_vertex>
	#include <fog_vertex>
}`,SF=`#define PHONG
uniform vec3 diffuse;
uniform vec3 emissive;
uniform vec3 specular;
uniform float shininess;
uniform float opacity;
#include <common>
#include <dithering_pars_fragment>
#include <color_pars_fragment>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <aomap_pars_fragment>
#include <lightmap_pars_fragment>
#include <emissivemap_pars_fragment>
#include <cube_uv_reflection_fragment>
#include <envmap_common_pars_fragment>
#include <envmap_pars_fragment>
#include <envmap_physical_pars_fragment>
#include <fog_pars_fragment>
#include <bsdfs>
#include <lights_pars_begin>
#include <normal_pars_fragment>
#include <lights_phong_pars_fragment>
#include <shadowmap_pars_fragment>
#include <bumpmap_pars_fragment>
#include <normalmap_pars_fragment>
#include <specularmap_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	vec4 diffuseColor = vec4( diffuse, opacity );
	#include <clipping_planes_fragment>
	ReflectedLight reflectedLight = ReflectedLight( vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ) );
	vec3 totalEmissiveRadiance = emissive;
	#include <logdepthbuf_fragment>
	#include <map_fragment>
	#include <color_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	#include <specularmap_fragment>
	#include <normal_fragment_begin>
	#include <normal_fragment_maps>
	#include <emissivemap_fragment>
	#include <lights_phong_fragment>
	#include <lights_fragment_begin>
	#include <lights_fragment_maps>
	#include <lights_fragment_end>
	#include <aomap_fragment>
	vec3 outgoingLight = reflectedLight.directDiffuse + reflectedLight.indirectDiffuse + reflectedLight.directSpecular + reflectedLight.indirectSpecular + totalEmissiveRadiance;
	#include <envmap_fragment>
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
	#include <premultiplied_alpha_fragment>
	#include <dithering_fragment>
}`,EF=`#define STANDARD
varying vec3 vViewPosition;
#ifdef USE_TRANSMISSION
	varying vec3 vWorldPosition;
#endif
#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <displacementmap_pars_vertex>
#include <color_pars_vertex>
#include <fog_pars_vertex>
#include <normal_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <shadowmap_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	#include <color_vertex>
	#include <morphinstance_vertex>
	#include <morphcolor_vertex>
	#include <batching_vertex>
	#include <beginnormal_vertex>
	#include <morphnormal_vertex>
	#include <skinbase_vertex>
	#include <skinnormal_vertex>
	#include <defaultnormal_vertex>
	#include <normal_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <displacementmap_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	vViewPosition = - mvPosition.xyz;
	#include <worldpos_vertex>
	#include <shadowmap_vertex>
	#include <fog_vertex>
#ifdef USE_TRANSMISSION
	vWorldPosition = worldPosition.xyz;
#endif
}`,wF=`#define STANDARD
#ifdef PHYSICAL
	#define IOR
	#define USE_SPECULAR
#endif
uniform vec3 diffuse;
uniform vec3 emissive;
uniform float roughness;
uniform float metalness;
uniform float opacity;
#ifdef IOR
	uniform float ior;
#endif
#ifdef USE_SPECULAR
	uniform float specularIntensity;
	uniform vec3 specularColor;
	#ifdef USE_SPECULAR_COLORMAP
		uniform sampler2D specularColorMap;
	#endif
	#ifdef USE_SPECULAR_INTENSITYMAP
		uniform sampler2D specularIntensityMap;
	#endif
#endif
#ifdef USE_CLEARCOAT
	uniform float clearcoat;
	uniform float clearcoatRoughness;
#endif
#ifdef USE_DISPERSION
	uniform float dispersion;
#endif
#ifdef USE_IRIDESCENCE
	uniform float iridescence;
	uniform float iridescenceIOR;
	uniform float iridescenceThicknessMinimum;
	uniform float iridescenceThicknessMaximum;
#endif
#ifdef USE_SHEEN
	uniform vec3 sheenColor;
	uniform float sheenRoughness;
	#ifdef USE_SHEEN_COLORMAP
		uniform sampler2D sheenColorMap;
	#endif
	#ifdef USE_SHEEN_ROUGHNESSMAP
		uniform sampler2D sheenRoughnessMap;
	#endif
#endif
#ifdef USE_ANISOTROPY
	uniform vec2 anisotropyVector;
	#ifdef USE_ANISOTROPYMAP
		uniform sampler2D anisotropyMap;
	#endif
#endif
varying vec3 vViewPosition;
#include <common>
#include <dithering_pars_fragment>
#include <color_pars_fragment>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <aomap_pars_fragment>
#include <lightmap_pars_fragment>
#include <emissivemap_pars_fragment>
#include <iridescence_fragment>
#include <cube_uv_reflection_fragment>
#include <envmap_common_pars_fragment>
#include <envmap_physical_pars_fragment>
#include <fog_pars_fragment>
#include <lights_pars_begin>
#include <normal_pars_fragment>
#include <lights_physical_pars_fragment>
#include <transmission_pars_fragment>
#include <shadowmap_pars_fragment>
#include <bumpmap_pars_fragment>
#include <normalmap_pars_fragment>
#include <clearcoat_pars_fragment>
#include <iridescence_pars_fragment>
#include <roughnessmap_pars_fragment>
#include <metalnessmap_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	vec4 diffuseColor = vec4( diffuse, opacity );
	#include <clipping_planes_fragment>
	ReflectedLight reflectedLight = ReflectedLight( vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ) );
	vec3 totalEmissiveRadiance = emissive;
	#include <logdepthbuf_fragment>
	#include <map_fragment>
	#include <color_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	#include <roughnessmap_fragment>
	#include <metalnessmap_fragment>
	#include <normal_fragment_begin>
	#include <normal_fragment_maps>
	#include <clearcoat_normal_fragment_begin>
	#include <clearcoat_normal_fragment_maps>
	#include <emissivemap_fragment>
	#include <lights_physical_fragment>
	#include <lights_fragment_begin>
	#include <lights_fragment_maps>
	#include <lights_fragment_end>
	#include <aomap_fragment>
	vec3 totalDiffuse = reflectedLight.directDiffuse + reflectedLight.indirectDiffuse;
	vec3 totalSpecular = reflectedLight.directSpecular + reflectedLight.indirectSpecular;
	#include <transmission_fragment>
	vec3 outgoingLight = totalDiffuse + totalSpecular + totalEmissiveRadiance;
	#ifdef USE_SHEEN
 
		outgoingLight = outgoingLight + sheenSpecularDirect + sheenSpecularIndirect;
 
 	#endif
	#ifdef USE_CLEARCOAT
		float dotNVcc = saturate( dot( geometryClearcoatNormal, geometryViewDir ) );
		vec3 Fcc = F_Schlick( material.clearcoatF0, material.clearcoatF90, dotNVcc );
		outgoingLight = outgoingLight * ( 1.0 - material.clearcoat * Fcc ) + ( clearcoatSpecularDirect + clearcoatSpecularIndirect ) * material.clearcoat;
	#endif
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
	#include <premultiplied_alpha_fragment>
	#include <dithering_fragment>
}`,CF=`#define TOON
varying vec3 vViewPosition;
#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <displacementmap_pars_vertex>
#include <color_pars_vertex>
#include <fog_pars_vertex>
#include <normal_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <shadowmap_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	#include <color_vertex>
	#include <morphinstance_vertex>
	#include <morphcolor_vertex>
	#include <batching_vertex>
	#include <beginnormal_vertex>
	#include <morphnormal_vertex>
	#include <skinbase_vertex>
	#include <skinnormal_vertex>
	#include <defaultnormal_vertex>
	#include <normal_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <displacementmap_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	vViewPosition = - mvPosition.xyz;
	#include <worldpos_vertex>
	#include <shadowmap_vertex>
	#include <fog_vertex>
}`,TF=`#define TOON
uniform vec3 diffuse;
uniform vec3 emissive;
uniform float opacity;
#include <common>
#include <dithering_pars_fragment>
#include <color_pars_fragment>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <aomap_pars_fragment>
#include <lightmap_pars_fragment>
#include <emissivemap_pars_fragment>
#include <gradientmap_pars_fragment>
#include <fog_pars_fragment>
#include <bsdfs>
#include <lights_pars_begin>
#include <normal_pars_fragment>
#include <lights_toon_pars_fragment>
#include <shadowmap_pars_fragment>
#include <bumpmap_pars_fragment>
#include <normalmap_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	vec4 diffuseColor = vec4( diffuse, opacity );
	#include <clipping_planes_fragment>
	ReflectedLight reflectedLight = ReflectedLight( vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ) );
	vec3 totalEmissiveRadiance = emissive;
	#include <logdepthbuf_fragment>
	#include <map_fragment>
	#include <color_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	#include <normal_fragment_begin>
	#include <normal_fragment_maps>
	#include <emissivemap_fragment>
	#include <lights_toon_fragment>
	#include <lights_fragment_begin>
	#include <lights_fragment_maps>
	#include <lights_fragment_end>
	#include <aomap_fragment>
	vec3 outgoingLight = reflectedLight.directDiffuse + reflectedLight.indirectDiffuse + totalEmissiveRadiance;
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
	#include <premultiplied_alpha_fragment>
	#include <dithering_fragment>
}`,DF=`uniform float size;
uniform float scale;
#include <common>
#include <color_pars_vertex>
#include <fog_pars_vertex>
#include <morphtarget_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
#ifdef USE_POINTS_UV
	varying vec2 vUv;
	uniform mat3 uvTransform;
#endif
void main() {
	#ifdef USE_POINTS_UV
		vUv = ( uvTransform * vec3( uv, 1 ) ).xy;
	#endif
	#include <color_vertex>
	#include <morphinstance_vertex>
	#include <morphcolor_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <project_vertex>
	gl_PointSize = size;
	#ifdef USE_SIZEATTENUATION
		bool isPerspective = isPerspectiveMatrix( projectionMatrix );
		if ( isPerspective ) gl_PointSize *= ( scale / - mvPosition.z );
	#endif
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	#include <worldpos_vertex>
	#include <fog_vertex>
}`,AF=`uniform vec3 diffuse;
uniform float opacity;
#include <common>
#include <color_pars_fragment>
#include <map_particle_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <fog_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	vec4 diffuseColor = vec4( diffuse, opacity );
	#include <clipping_planes_fragment>
	vec3 outgoingLight = vec3( 0.0 );
	#include <logdepthbuf_fragment>
	#include <map_particle_fragment>
	#include <color_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	outgoingLight = diffuseColor.rgb;
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
	#include <premultiplied_alpha_fragment>
}`,IF=`#include <common>
#include <batching_pars_vertex>
#include <fog_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <shadowmap_pars_vertex>
void main() {
	#include <batching_vertex>
	#include <beginnormal_vertex>
	#include <morphinstance_vertex>
	#include <morphnormal_vertex>
	#include <skinbase_vertex>
	#include <skinnormal_vertex>
	#include <defaultnormal_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <worldpos_vertex>
	#include <shadowmap_vertex>
	#include <fog_vertex>
}`,RF=`uniform vec3 color;
uniform float opacity;
#include <common>
#include <fog_pars_fragment>
#include <bsdfs>
#include <lights_pars_begin>
#include <logdepthbuf_pars_fragment>
#include <shadowmap_pars_fragment>
#include <shadowmask_pars_fragment>
void main() {
	#include <logdepthbuf_fragment>
	gl_FragColor = vec4( color, opacity * ( 1.0 - getShadowMask() ) );
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
	#include <premultiplied_alpha_fragment>
}`,NF=`uniform float rotation;
uniform vec2 center;
#include <common>
#include <uv_pars_vertex>
#include <fog_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	vec4 mvPosition = modelViewMatrix[ 3 ];
	vec2 scale = vec2( length( modelMatrix[ 0 ].xyz ), length( modelMatrix[ 1 ].xyz ) );
	#ifndef USE_SIZEATTENUATION
		bool isPerspective = isPerspectiveMatrix( projectionMatrix );
		if ( isPerspective ) scale *= - mvPosition.z;
	#endif
	vec2 alignedPosition = ( position.xy - ( center - vec2( 0.5 ) ) ) * scale;
	vec2 rotatedPosition;
	rotatedPosition.x = cos( rotation ) * alignedPosition.x - sin( rotation ) * alignedPosition.y;
	rotatedPosition.y = sin( rotation ) * alignedPosition.x + cos( rotation ) * alignedPosition.y;
	mvPosition.xy += rotatedPosition;
	gl_Position = projectionMatrix * mvPosition;
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	#include <fog_vertex>
}`,PF=`uniform vec3 diffuse;
uniform float opacity;
#include <common>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <fog_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	vec4 diffuseColor = vec4( diffuse, opacity );
	#include <clipping_planes_fragment>
	vec3 outgoingLight = vec3( 0.0 );
	#include <logdepthbuf_fragment>
	#include <map_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	outgoingLight = diffuseColor.rgb;
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
}`,Je={alphahash_fragment:eP,alphahash_pars_fragment:tP,alphamap_fragment:nP,alphamap_pars_fragment:iP,alphatest_fragment:rP,alphatest_pars_fragment:sP,aomap_fragment:oP,aomap_pars_fragment:aP,batching_pars_vertex:cP,batching_vertex:lP,begin_vertex:uP,beginnormal_vertex:dP,bsdfs:fP,iridescence_fragment:hP,bumpmap_pars_fragment:pP,clipping_planes_fragment:mP,clipping_planes_pars_fragment:gP,clipping_planes_pars_vertex:vP,clipping_planes_vertex:yP,color_fragment:_P,color_pars_fragment:xP,color_pars_vertex:MP,color_vertex:bP,common:SP,cube_uv_reflection_fragment:EP,defaultnormal_vertex:wP,displacementmap_pars_vertex:CP,displacementmap_vertex:TP,emissivemap_fragment:DP,emissivemap_pars_fragment:AP,colorspace_fragment:IP,colorspace_pars_fragment:RP,envmap_fragment:NP,envmap_common_pars_fragment:PP,envmap_pars_fragment:OP,envmap_pars_vertex:FP,envmap_physical_pars_fragment:$P,envmap_vertex:LP,fog_vertex:kP,fog_pars_vertex:UP,fog_fragment:BP,fog_pars_fragment:VP,gradientmap_pars_fragment:HP,lightmap_pars_fragment:zP,lights_lambert_fragment:GP,lights_lambert_pars_fragment:jP,lights_pars_begin:WP,lights_toon_fragment:qP,lights_toon_pars_fragment:XP,lights_phong_fragment:YP,lights_phong_pars_fragment:ZP,lights_physical_fragment:JP,lights_physical_pars_fragment:KP,lights_fragment_begin:QP,lights_fragment_maps:eO,lights_fragment_end:tO,lightprobes_pars_fragment:nO,logdepthbuf_fragment:iO,logdepthbuf_pars_fragment:rO,logdepthbuf_pars_vertex:sO,logdepthbuf_vertex:oO,map_fragment:aO,map_pars_fragment:cO,map_particle_fragment:lO,map_particle_pars_fragment:uO,metalnessmap_fragment:dO,metalnessmap_pars_fragment:fO,morphinstance_vertex:hO,morphcolor_vertex:pO,morphnormal_vertex:mO,morphtarget_pars_vertex:gO,morphtarget_vertex:vO,normal_fragment_begin:yO,normal_fragment_maps:_O,normal_pars_fragment:xO,normal_pars_vertex:MO,normal_vertex:bO,normalmap_pars_fragment:SO,clearcoat_normal_fragment_begin:EO,clearcoat_normal_fragment_maps:wO,clearcoat_pars_fragment:CO,iridescence_pars_fragment:TO,opaque_fragment:DO,packing:AO,premultiplied_alpha_fragment:IO,project_vertex:RO,dithering_fragment:NO,dithering_pars_fragment:PO,roughnessmap_fragment:OO,roughnessmap_pars_fragment:FO,shadowmap_pars_fragment:LO,shadowmap_pars_vertex:kO,shadowmap_vertex:UO,shadowmask_pars_fragment:BO,skinbase_vertex:VO,skinning_pars_vertex:HO,skinning_vertex:zO,skinnormal_vertex:GO,specularmap_fragment:jO,specularmap_pars_fragment:WO,tonemapping_fragment:$O,tonemapping_pars_fragment:qO,transmission_fragment:XO,transmission_pars_fragment:YO,uv_pars_fragment:ZO,uv_pars_vertex:JO,uv_vertex:KO,worldpos_vertex:QO,background_vert:eF,background_frag:tF,backgroundCube_vert:nF,backgroundCube_frag:iF,cube_vert:rF,cube_frag:sF,depth_vert:oF,depth_frag:aF,distance_vert:cF,distance_frag:lF,equirect_vert:uF,equirect_frag:dF,linedashed_vert:fF,linedashed_frag:hF,meshbasic_vert:pF,meshbasic_frag:mF,meshlambert_vert:gF,meshlambert_frag:vF,meshmatcap_vert:yF,meshmatcap_frag:_F,meshnormal_vert:xF,meshnormal_frag:MF,meshphong_vert:bF,meshphong_frag:SF,meshphysical_vert:EF,meshphysical_frag:wF,meshtoon_vert:CF,meshtoon_frag:TF,points_vert:DF,points_frag:AF,shadow_vert:IF,shadow_frag:RF,sprite_vert:NF,sprite_frag:PF},fe={common:{diffuse:{value:new ct(16777215)},opacity:{value:1},map:{value:null},mapTransform:{value:new Be},alphaMap:{value:null},alphaMapTransform:{value:new Be},alphaTest:{value:0}},specularmap:{specularMap:{value:null},specularMapTransform:{value:new Be}},envmap:{envMap:{value:null},envMapRotation:{value:new Be},reflectivity:{value:1},ior:{value:1.5},refractionRatio:{value:.98},dfgLUT:{value:null}},aomap:{aoMap:{value:null},aoMapIntensity:{value:1},aoMapTransform:{value:new Be}},lightmap:{lightMap:{value:null},lightMapIntensity:{value:1},lightMapTransform:{value:new Be}},bumpmap:{bumpMap:{value:null},bumpMapTransform:{value:new Be},bumpScale:{value:1}},normalmap:{normalMap:{value:null},normalMapTransform:{value:new Be},normalScale:{value:new gt(1,1)}},displacementmap:{displacementMap:{value:null},displacementMapTransform:{value:new Be},displacementScale:{value:1},displacementBias:{value:0}},emissivemap:{emissiveMap:{value:null},emissiveMapTransform:{value:new Be}},metalnessmap:{metalnessMap:{value:null},metalnessMapTransform:{value:new Be}},roughnessmap:{roughnessMap:{value:null},roughnessMapTransform:{value:new Be}},gradientmap:{gradientMap:{value:null}},fog:{fogDensity:{value:25e-5},fogNear:{value:1},fogFar:{value:2e3},fogColor:{value:new ct(16777215)}},lights:{ambientLightColor:{value:[]},lightProbe:{value:[]},directionalLights:{value:[],properties:{direction:{},color:{}}},directionalLightShadows:{value:[],properties:{shadowIntensity:1,shadowBias:{},shadowNormalBias:{},shadowRadius:{},shadowMapSize:{}}},directionalShadowMatrix:{value:[]},spotLights:{value:[],properties:{color:{},position:{},direction:{},distance:{},coneCos:{},penumbraCos:{},decay:{}}},spotLightShadows:{value:[],properties:{shadowIntensity:1,shadowBias:{},shadowNormalBias:{},shadowRadius:{},shadowMapSize:{}}},spotLightMap:{value:[]},spotLightMatrix:{value:[]},pointLights:{value:[],properties:{color:{},position:{},decay:{},distance:{}}},pointLightShadows:{value:[],properties:{shadowIntensity:1,shadowBias:{},shadowNormalBias:{},shadowRadius:{},shadowMapSize:{},shadowCameraNear:{},shadowCameraFar:{}}},pointShadowMatrix:{value:[]},hemisphereLights:{value:[],properties:{direction:{},skyColor:{},groundColor:{}}},rectAreaLights:{value:[],properties:{color:{},position:{},width:{},height:{}}},ltc_1:{value:null},ltc_2:{value:null},probesSH:{value:null},probesMin:{value:new k},probesMax:{value:new k},probesResolution:{value:new k}},points:{diffuse:{value:new ct(16777215)},opacity:{value:1},size:{value:1},scale:{value:1},map:{value:null},alphaMap:{value:null},alphaMapTransform:{value:new Be},alphaTest:{value:0},uvTransform:{value:new Be}},sprite:{diffuse:{value:new ct(16777215)},opacity:{value:1},center:{value:new gt(.5,.5)},rotation:{value:0},map:{value:null},mapTransform:{value:new Be},alphaMap:{value:null},alphaMapTransform:{value:new Be},alphaTest:{value:0}}},qi={basic:{uniforms:Dn([fe.common,fe.specularmap,fe.envmap,fe.aomap,fe.lightmap,fe.fog]),vertexShader:Je.meshbasic_vert,fragmentShader:Je.meshbasic_frag},lambert:{uniforms:Dn([fe.common,fe.specularmap,fe.envmap,fe.aomap,fe.lightmap,fe.emissivemap,fe.bumpmap,fe.normalmap,fe.displacementmap,fe.fog,fe.lights,{emissive:{value:new ct(0)},envMapIntensity:{value:1}}]),vertexShader:Je.meshlambert_vert,fragmentShader:Je.meshlambert_frag},phong:{uniforms:Dn([fe.common,fe.specularmap,fe.envmap,fe.aomap,fe.lightmap,fe.emissivemap,fe.bumpmap,fe.normalmap,fe.displacementmap,fe.fog,fe.lights,{emissive:{value:new ct(0)},specular:{value:new ct(1118481)},shininess:{value:30},envMapIntensity:{value:1}}]),vertexShader:Je.meshphong_vert,fragmentShader:Je.meshphong_frag},standard:{uniforms:Dn([fe.common,fe.envmap,fe.aomap,fe.lightmap,fe.emissivemap,fe.bumpmap,fe.normalmap,fe.displacementmap,fe.roughnessmap,fe.metalnessmap,fe.fog,fe.lights,{emissive:{value:new ct(0)},roughness:{value:1},metalness:{value:0},envMapIntensity:{value:1}}]),vertexShader:Je.meshphysical_vert,fragmentShader:Je.meshphysical_frag},toon:{uniforms:Dn([fe.common,fe.aomap,fe.lightmap,fe.emissivemap,fe.bumpmap,fe.normalmap,fe.displacementmap,fe.gradientmap,fe.fog,fe.lights,{emissive:{value:new ct(0)}}]),vertexShader:Je.meshtoon_vert,fragmentShader:Je.meshtoon_frag},matcap:{uniforms:Dn([fe.common,fe.bumpmap,fe.normalmap,fe.displacementmap,fe.fog,{matcap:{value:null}}]),vertexShader:Je.meshmatcap_vert,fragmentShader:Je.meshmatcap_frag},points:{uniforms:Dn([fe.points,fe.fog]),vertexShader:Je.points_vert,fragmentShader:Je.points_frag},dashed:{uniforms:Dn([fe.common,fe.fog,{scale:{value:1},dashSize:{value:1},totalSize:{value:2}}]),vertexShader:Je.linedashed_vert,fragmentShader:Je.linedashed_frag},depth:{uniforms:Dn([fe.common,fe.displacementmap]),vertexShader:Je.depth_vert,fragmentShader:Je.depth_frag},normal:{uniforms:Dn([fe.common,fe.bumpmap,fe.normalmap,fe.displacementmap,{opacity:{value:1}}]),vertexShader:Je.meshnormal_vert,fragmentShader:Je.meshnormal_frag},sprite:{uniforms:Dn([fe.sprite,fe.fog]),vertexShader:Je.sprite_vert,fragmentShader:Je.sprite_frag},background:{uniforms:{uvTransform:{value:new Be},t2D:{value:null},backgroundIntensity:{value:1}},vertexShader:Je.background_vert,fragmentShader:Je.background_frag},backgroundCube:{uniforms:{envMap:{value:null},backgroundBlurriness:{value:0},backgroundIntensity:{value:1},backgroundRotation:{value:new Be}},vertexShader:Je.backgroundCube_vert,fragmentShader:Je.backgroundCube_frag},cube:{uniforms:{tCube:{value:null},tFlip:{value:-1},opacity:{value:1}},vertexShader:Je.cube_vert,fragmentShader:Je.cube_frag},equirect:{uniforms:{tEquirect:{value:null}},vertexShader:Je.equirect_vert,fragmentShader:Je.equirect_frag},distance:{uniforms:Dn([fe.common,fe.displacementmap,{referencePosition:{value:new k},nearDistance:{value:1},farDistance:{value:1e3}}]),vertexShader:Je.distance_vert,fragmentShader:Je.distance_frag},shadow:{uniforms:Dn([fe.lights,fe.fog,{color:{value:new ct(0)},opacity:{value:1}}]),vertexShader:Je.shadow_vert,fragmentShader:Je.shadow_frag}};qi.physical={uniforms:Dn([qi.standard.uniforms,{clearcoat:{value:0},clearcoatMap:{value:null},clearcoatMapTransform:{value:new Be},clearcoatNormalMap:{value:null},clearcoatNormalMapTransform:{value:new Be},clearcoatNormalScale:{value:new gt(1,1)},clearcoatRoughness:{value:0},clearcoatRoughnessMap:{value:null},clearcoatRoughnessMapTransform:{value:new Be},dispersion:{value:0},iridescence:{value:0},iridescenceMap:{value:null},iridescenceMapTransform:{value:new Be},iridescenceIOR:{value:1.3},iridescenceThicknessMinimum:{value:100},iridescenceThicknessMaximum:{value:400},iridescenceThicknessMap:{value:null},iridescenceThicknessMapTransform:{value:new Be},sheen:{value:0},sheenColor:{value:new ct(0)},sheenColorMap:{value:null},sheenColorMapTransform:{value:new Be},sheenRoughness:{value:1},sheenRoughnessMap:{value:null},sheenRoughnessMapTransform:{value:new Be},transmission:{value:0},transmissionMap:{value:null},transmissionMapTransform:{value:new Be},transmissionSamplerSize:{value:new gt},transmissionSamplerMap:{value:null},thickness:{value:0},thicknessMap:{value:null},thicknessMapTransform:{value:new Be},attenuationDistance:{value:0},attenuationColor:{value:new ct(0)},specularColor:{value:new ct(1,1,1)},specularColorMap:{value:null},specularColorMapTransform:{value:new Be},specularIntensity:{value:1},specularIntensityMap:{value:null},specularIntensityMapTransform:{value:new Be},anisotropyVector:{value:new gt},anisotropyMap:{value:null},anisotropyMapTransform:{value:new Be}}]),vertexShader:Je.meshphysical_vert,fragmentShader:Je.meshphysical_frag};var uh={r:0,b:0,g:0},OF=new Lt,SE=new Be;SE.set(-1,0,0,0,1,0,0,0,1);function FF(n,e,t,i,r,s){let o=new ct(0),a=r===!0?0:1,c,l,u=null,f=0,d=null;function h(b){let w=b.isScene===!0?b.background:null;if(w&&w.isTexture){let S=b.backgroundBlurriness>0;w=e.get(w,S)}return w}function g(b){let w=!1,S=h(b);S===null?m(o,a):S&&S.isColor&&(m(S,1),w=!0);let D=n.xr.getEnvironmentBlendMode();D==="additive"?t.buffers.color.setClear(0,0,0,1,s):D==="alpha-blend"&&t.buffers.color.setClear(0,0,0,0,s),(n.autoClear||w)&&(t.buffers.depth.setTest(!0),t.buffers.depth.setMask(!0),t.buffers.color.setMask(!0),n.clear(n.autoClearColor,n.autoClearDepth,n.autoClearStencil))}function x(b,w){let S=h(w);S&&(S.isCubeTexture||S.mapping===Yc)?(l===void 0&&(l=new tn(new Zr(1,1,1),new Xn({name:"BackgroundCubeMaterial",uniforms:Gs(qi.backgroundCube.uniforms),vertexShader:qi.backgroundCube.vertexShader,fragmentShader:qi.backgroundCube.fragmentShader,side:mn,depthTest:!1,depthWrite:!1,fog:!1,allowOverride:!1})),l.geometry.deleteAttribute("normal"),l.geometry.deleteAttribute("uv"),l.onBeforeRender=function(D,E,A){this.matrixWorld.copyPosition(A.matrixWorld)},Object.defineProperty(l.material,"envMap",{get:function(){return this.uniforms.envMap.value}}),i.update(l)),l.material.uniforms.envMap.value=S,l.material.uniforms.backgroundBlurriness.value=w.backgroundBlurriness,l.material.uniforms.backgroundIntensity.value=w.backgroundIntensity,l.material.uniforms.backgroundRotation.value.setFromMatrix4(OF.makeRotationFromEuler(w.backgroundRotation)).transpose(),S.isCubeTexture&&S.isRenderTargetTexture===!1&&l.material.uniforms.backgroundRotation.value.premultiply(SE),l.material.toneMapped=at.getTransfer(S.colorSpace)!==xt,(u!==S||f!==S.version||d!==n.toneMapping)&&(l.material.needsUpdate=!0,u=S,f=S.version,d=n.toneMapping),l.layers.enableAll(),b.unshift(l,l.geometry,l.material,0,0,null)):S&&S.isTexture&&(c===void 0&&(c=new tn(new zc(2,2),new Xn({name:"BackgroundMaterial",uniforms:Gs(qi.background.uniforms),vertexShader:qi.background.vertexShader,fragmentShader:qi.background.fragmentShader,side:xr,depthTest:!1,depthWrite:!1,fog:!1,allowOverride:!1})),c.geometry.deleteAttribute("normal"),Object.defineProperty(c.material,"map",{get:function(){return this.uniforms.t2D.value}}),i.update(c)),c.material.uniforms.t2D.value=S,c.material.uniforms.backgroundIntensity.value=w.backgroundIntensity,c.material.toneMapped=at.getTransfer(S.colorSpace)!==xt,S.matrixAutoUpdate===!0&&S.updateMatrix(),c.material.uniforms.uvTransform.value.copy(S.matrix),(u!==S||f!==S.version||d!==n.toneMapping)&&(c.material.needsUpdate=!0,u=S,f=S.version,d=n.toneMapping),c.layers.enableAll(),b.unshift(c,c.geometry,c.material,0,0,null))}function m(b,w){b.getRGB(uh,ly(n)),t.buffers.color.setClear(uh.r,uh.g,uh.b,w,s)}function p(){l!==void 0&&(l.geometry.dispose(),l.material.dispose(),l=void 0),c!==void 0&&(c.geometry.dispose(),c.material.dispose(),c=void 0)}return{getClearColor:function(){return o},setClearColor:function(b,w=1){o.set(b),a=w,m(o,a)},getClearAlpha:function(){return a},setClearAlpha:function(b){a=b,m(o,a)},render:g,addToRenderList:x,dispose:p}}function LF(n,e){let t=n.getParameter(n.MAX_VERTEX_ATTRIBS),i={},r=d(null),s=r,o=!1;function a(T,F,G,W,N){let H=!1,U=f(T,W,G,F);s!==U&&(s=U,l(s.object)),H=h(T,W,G,N),H&&g(T,W,G,N),N!==null&&e.update(N,n.ELEMENT_ARRAY_BUFFER),(H||o)&&(o=!1,S(T,F,G,W),N!==null&&n.bindBuffer(n.ELEMENT_ARRAY_BUFFER,e.get(N).buffer))}function c(){return n.createVertexArray()}function l(T){return n.bindVertexArray(T)}function u(T){return n.deleteVertexArray(T)}function f(T,F,G,W){let N=W.wireframe===!0,H=i[F.id];H===void 0&&(H={},i[F.id]=H);let U=T.isInstancedMesh===!0?T.id:0,ee=H[U];ee===void 0&&(ee={},H[U]=ee);let te=ee[G.id];te===void 0&&(te={},ee[G.id]=te);let he=te[N];return he===void 0&&(he=d(c()),te[N]=he),he}function d(T){let F=[],G=[],W=[];for(let N=0;N<t;N++)F[N]=0,G[N]=0,W[N]=0;return{geometry:null,program:null,wireframe:!1,newAttributes:F,enabledAttributes:G,attributeDivisors:W,object:T,attributes:{},index:null}}function h(T,F,G,W){let N=s.attributes,H=F.attributes,U=0,ee=G.getAttributes();for(let te in ee)if(ee[te].location>=0){let Se=N[te],De=H[te];if(De===void 0&&(te==="instanceMatrix"&&T.instanceMatrix&&(De=T.instanceMatrix),te==="instanceColor"&&T.instanceColor&&(De=T.instanceColor)),Se===void 0||Se.attribute!==De||De&&Se.data!==De.data)return!0;U++}return s.attributesNum!==U||s.index!==W}function g(T,F,G,W){let N={},H=F.attributes,U=0,ee=G.getAttributes();for(let te in ee)if(ee[te].location>=0){let Se=H[te];Se===void 0&&(te==="instanceMatrix"&&T.instanceMatrix&&(Se=T.instanceMatrix),te==="instanceColor"&&T.instanceColor&&(Se=T.instanceColor));let De={};De.attribute=Se,Se&&Se.data&&(De.data=Se.data),N[te]=De,U++}s.attributes=N,s.attributesNum=U,s.index=W}function x(){let T=s.newAttributes;for(let F=0,G=T.length;F<G;F++)T[F]=0}function m(T){p(T,0)}function p(T,F){let G=s.newAttributes,W=s.enabledAttributes,N=s.attributeDivisors;G[T]=1,W[T]===0&&(n.enableVertexAttribArray(T),W[T]=1),N[T]!==F&&(n.vertexAttribDivisor(T,F),N[T]=F)}function b(){let T=s.newAttributes,F=s.enabledAttributes;for(let G=0,W=F.length;G<W;G++)F[G]!==T[G]&&(n.disableVertexAttribArray(G),F[G]=0)}function w(T,F,G,W,N,H,U){U===!0?n.vertexAttribIPointer(T,F,G,N,H):n.vertexAttribPointer(T,F,G,W,N,H)}function S(T,F,G,W){x();let N=W.attributes,H=G.getAttributes(),U=F.defaultAttributeValues;for(let ee in H){let te=H[ee];if(te.location>=0){let he=N[ee];if(he===void 0&&(ee==="instanceMatrix"&&T.instanceMatrix&&(he=T.instanceMatrix),ee==="instanceColor"&&T.instanceColor&&(he=T.instanceColor)),he!==void 0){let Se=he.normalized,De=he.itemSize,pt=e.get(he);if(pt===void 0)continue;let Mt=pt.buffer,$e=pt.type,J=pt.bytesPerElement,ve=$e===n.INT||$e===n.UNSIGNED_INT||he.gpuType===wf;if(he.isInterleavedBufferAttribute){let se=he.data,Fe=se.stride,Ve=he.offset;if(se.isInstancedInterleavedBuffer){for(let ke=0;ke<te.locationSize;ke++)p(te.location+ke,se.meshPerAttribute);T.isInstancedMesh!==!0&&W._maxInstanceCount===void 0&&(W._maxInstanceCount=se.meshPerAttribute*se.count)}else for(let ke=0;ke<te.locationSize;ke++)m(te.location+ke);n.bindBuffer(n.ARRAY_BUFFER,Mt);for(let ke=0;ke<te.locationSize;ke++)w(te.location+ke,De/te.locationSize,$e,Se,Fe*J,(Ve+De/te.locationSize*ke)*J,ve)}else{if(he.isInstancedBufferAttribute){for(let se=0;se<te.locationSize;se++)p(te.location+se,he.meshPerAttribute);T.isInstancedMesh!==!0&&W._maxInstanceCount===void 0&&(W._maxInstanceCount=he.meshPerAttribute*he.count)}else for(let se=0;se<te.locationSize;se++)m(te.location+se);n.bindBuffer(n.ARRAY_BUFFER,Mt);for(let se=0;se<te.locationSize;se++)w(te.location+se,De/te.locationSize,$e,Se,De*J,De/te.locationSize*se*J,ve)}}else if(U!==void 0){let Se=U[ee];if(Se!==void 0)switch(Se.length){case 2:n.vertexAttrib2fv(te.location,Se);break;case 3:n.vertexAttrib3fv(te.location,Se);break;case 4:n.vertexAttrib4fv(te.location,Se);break;default:n.vertexAttrib1fv(te.location,Se)}}}}b()}function D(){C();for(let T in i){let F=i[T];for(let G in F){let W=F[G];for(let N in W){let H=W[N];for(let U in H)u(H[U].object),delete H[U];delete W[N]}}delete i[T]}}function E(T){if(i[T.id]===void 0)return;let F=i[T.id];for(let G in F){let W=F[G];for(let N in W){let H=W[N];for(let U in H)u(H[U].object),delete H[U];delete W[N]}}delete i[T.id]}function A(T){for(let F in i){let G=i[F];for(let W in G){let N=G[W];if(N[T.id]===void 0)continue;let H=N[T.id];for(let U in H)u(H[U].object),delete H[U];delete N[T.id]}}}function y(T){for(let F in i){let G=i[F],W=T.isInstancedMesh===!0?T.id:0,N=G[W];if(N!==void 0){for(let H in N){let U=N[H];for(let ee in U)u(U[ee].object),delete U[ee];delete N[H]}delete G[W],Object.keys(G).length===0&&delete i[F]}}}function C(){P(),o=!0,s!==r&&(s=r,l(s.object))}function P(){r.geometry=null,r.program=null,r.wireframe=!1}return{setup:a,reset:C,resetDefaultState:P,dispose:D,releaseStatesOfGeometry:E,releaseStatesOfObject:y,releaseStatesOfProgram:A,initAttributes:x,enableAttribute:m,disableUnusedAttributes:b}}function kF(n,e,t){let i;function r(c){i=c}function s(c,l){n.drawArrays(i,c,l),t.update(l,i,1)}function o(c,l,u){u!==0&&(n.drawArraysInstanced(i,c,l,u),t.update(l,i,u))}function a(c,l,u){if(u===0)return;e.get("WEBGL_multi_draw").multiDrawArraysWEBGL(i,c,0,l,0,u);let d=0;for(let h=0;h<u;h++)d+=l[h];t.update(d,i,1)}this.setMode=r,this.render=s,this.renderInstances=o,this.renderMultiDraw=a}function UF(n,e,t,i){let r;function s(){if(r!==void 0)return r;if(e.has("EXT_texture_filter_anisotropic")===!0){let A=e.get("EXT_texture_filter_anisotropic");r=n.getParameter(A.MAX_TEXTURE_MAX_ANISOTROPY_EXT)}else r=0;return r}function o(A){return!(A!==si&&i.convert(A)!==n.getParameter(n.IMPLEMENTATION_COLOR_READ_FORMAT))}function a(A){let y=A===Wi&&(e.has("EXT_color_buffer_half_float")||e.has("EXT_color_buffer_float"));return!(A!==kn&&i.convert(A)!==n.getParameter(n.IMPLEMENTATION_COLOR_READ_TYPE)&&A!==wi&&!y)}function c(A){if(A==="highp"){if(n.getShaderPrecisionFormat(n.VERTEX_SHADER,n.HIGH_FLOAT).precision>0&&n.getShaderPrecisionFormat(n.FRAGMENT_SHADER,n.HIGH_FLOAT).precision>0)return"highp";A="mediump"}return A==="mediump"&&n.getShaderPrecisionFormat(n.VERTEX_SHADER,n.MEDIUM_FLOAT).precision>0&&n.getShaderPrecisionFormat(n.FRAGMENT_SHADER,n.MEDIUM_FLOAT).precision>0?"mediump":"lowp"}let l=t.precision!==void 0?t.precision:"highp",u=c(l);u!==l&&(Oe("WebGLRenderer:",l,"not supported, using",u,"instead."),l=u);let f=t.logarithmicDepthBuffer===!0,d=t.reversedDepthBuffer===!0&&e.has("EXT_clip_control");t.reversedDepthBuffer===!0&&d===!1&&Oe("WebGLRenderer: Unable to use reversed depth buffer due to missing EXT_clip_control extension. Fallback to default depth buffer.");let h=n.getParameter(n.MAX_TEXTURE_IMAGE_UNITS),g=n.getParameter(n.MAX_VERTEX_TEXTURE_IMAGE_UNITS),x=n.getParameter(n.MAX_TEXTURE_SIZE),m=n.getParameter(n.MAX_CUBE_MAP_TEXTURE_SIZE),p=n.getParameter(n.MAX_VERTEX_ATTRIBS),b=n.getParameter(n.MAX_VERTEX_UNIFORM_VECTORS),w=n.getParameter(n.MAX_VARYING_VECTORS),S=n.getParameter(n.MAX_FRAGMENT_UNIFORM_VECTORS),D=n.getParameter(n.MAX_SAMPLES),E=n.getParameter(n.SAMPLES);return{isWebGL2:!0,getMaxAnisotropy:s,getMaxPrecision:c,textureFormatReadable:o,textureTypeReadable:a,precision:l,logarithmicDepthBuffer:f,reversedDepthBuffer:d,maxTextures:h,maxVertexTextures:g,maxTextureSize:x,maxCubemapSize:m,maxAttributes:p,maxVertexUniforms:b,maxVaryings:w,maxFragmentUniforms:S,maxSamples:D,samples:E}}function BF(n){let e=this,t=null,i=0,r=!1,s=!1,o=new Ui,a=new Be,c={value:null,needsUpdate:!1};this.uniform=c,this.numPlanes=0,this.numIntersection=0,this.init=function(f,d){let h=f.length!==0||d||i!==0||r;return r=d,i=f.length,h},this.beginShadows=function(){s=!0,u(null)},this.endShadows=function(){s=!1},this.setGlobalState=function(f,d){t=u(f,d,0)},this.setState=function(f,d,h){let g=f.clippingPlanes,x=f.clipIntersection,m=f.clipShadows,p=n.get(f);if(!r||g===null||g.length===0||s&&!m)s?u(null):l();else{let b=s?0:i,w=b*4,S=p.clippingState||null;c.value=S,S=u(g,d,w,h);for(let D=0;D!==w;++D)S[D]=t[D];p.clippingState=S,this.numIntersection=x?this.numPlanes:0,this.numPlanes+=b}};function l(){c.value!==t&&(c.value=t,c.needsUpdate=i>0),e.numPlanes=i,e.numIntersection=0}function u(f,d,h,g){let x=f!==null?f.length:0,m=null;if(x!==0){if(m=c.value,g!==!0||m===null){let p=h+x*4,b=d.matrixWorldInverse;a.getNormalMatrix(b),(m===null||m.length<p)&&(m=new Float32Array(p));for(let w=0,S=h;w!==x;++w,S+=4)o.copy(f[w]).applyMatrix4(b,a),o.normal.toArray(m,S),m[S+3]=o.constant}c.value=m,c.needsUpdate=!0}return e.numPlanes=x,e.numIntersection=0,m}}var ss=4,eE=[.125,.215,.35,.446,.526,.582],js=20,VF=256,rl=new ha,tE=new ct,hy=null,py=0,my=0,gy=!1,HF=new k,fh=class{constructor(e){this._renderer=e,this._pingPongRenderTarget=null,this._lodMax=0,this._cubeSize=0,this._sizeLods=[],this._sigmas=[],this._lodMeshes=[],this._backgroundBox=null,this._cubemapMaterial=null,this._equirectMaterial=null,this._blurMaterial=null,this._ggxMaterial=null}fromScene(e,t=0,i=.1,r=100,s={}){let{size:o=256,position:a=HF}=s;hy=this._renderer.getRenderTarget(),py=this._renderer.getActiveCubeFace(),my=this._renderer.getActiveMipmapLevel(),gy=this._renderer.xr.enabled,this._renderer.xr.enabled=!1,this._setSize(o);let c=this._allocateTargets();return c.depthBuffer=!0,this._sceneToCubeUV(e,i,r,c,a),t>0&&this._blur(c,0,0,t),this._applyPMREM(c),this._cleanup(c),c}fromEquirectangular(e,t=null){return this._fromTexture(e,t)}fromCubemap(e,t=null){return this._fromTexture(e,t)}compileCubemapShader(){this._cubemapMaterial===null&&(this._cubemapMaterial=rE(),this._compileMaterial(this._cubemapMaterial))}compileEquirectangularShader(){this._equirectMaterial===null&&(this._equirectMaterial=iE(),this._compileMaterial(this._equirectMaterial))}dispose(){this._dispose(),this._cubemapMaterial!==null&&this._cubemapMaterial.dispose(),this._equirectMaterial!==null&&this._equirectMaterial.dispose(),this._backgroundBox!==null&&(this._backgroundBox.geometry.dispose(),this._backgroundBox.material.dispose())}_setSize(e){this._lodMax=Math.floor(Math.log2(e)),this._cubeSize=Math.pow(2,this._lodMax)}_dispose(){this._blurMaterial!==null&&this._blurMaterial.dispose(),this._ggxMaterial!==null&&this._ggxMaterial.dispose(),this._pingPongRenderTarget!==null&&this._pingPongRenderTarget.dispose();for(let e=0;e<this._lodMeshes.length;e++)this._lodMeshes[e].geometry.dispose()}_cleanup(e){this._renderer.setRenderTarget(hy,py,my),this._renderer.xr.enabled=gy,e.scissorTest=!1,va(e,0,0,e.width,e.height)}_fromTexture(e,t){e.mapping===ts||e.mapping===zs?this._setSize(e.image.length===0?16:e.image[0].width||e.image[0].image.width):this._setSize(e.image.width/4),hy=this._renderer.getRenderTarget(),py=this._renderer.getActiveCubeFace(),my=this._renderer.getActiveMipmapLevel(),gy=this._renderer.xr.enabled,this._renderer.xr.enabled=!1;let i=t||this._allocateTargets();return this._textureToCubeUV(e,i),this._applyPMREM(i),this._cleanup(i),i}_allocateTargets(){let e=3*Math.max(this._cubeSize,112),t=4*this._cubeSize,i={magFilter:pn,minFilter:pn,generateMipmaps:!1,type:Wi,format:si,colorSpace:Ic,depthBuffer:!1},r=nE(e,t,i);if(this._pingPongRenderTarget===null||this._pingPongRenderTarget.width!==e||this._pingPongRenderTarget.height!==t){this._pingPongRenderTarget!==null&&this._dispose(),this._pingPongRenderTarget=nE(e,t,i);let{_lodMax:s}=this;({lodMeshes:this._lodMeshes,sizeLods:this._sizeLods,sigmas:this._sigmas}=zF(s)),this._blurMaterial=jF(s,e,t),this._ggxMaterial=GF(s,e,t)}return r}_compileMaterial(e){let t=new tn(new Tn,e);this._renderer.compile(t,rl)}_sceneToCubeUV(e,t,i,r,s){let c=new hn(90,1,t,i),l=[1,-1,1,1,1,1],u=[1,1,1,-1,-1,-1],f=this._renderer,d=f.autoClear,h=f.toneMapping;f.getClearColor(tE),f.toneMapping=Si,f.autoClear=!1,f.state.buffers.depth.getReversed()&&(f.setRenderTarget(r),f.clearDepth(),f.setRenderTarget(null)),this._backgroundBox===null&&(this._backgroundBox=new tn(new Zr,new Vs({name:"PMREM.Background",side:mn,depthWrite:!1,depthTest:!1})));let x=this._backgroundBox,m=x.material,p=!1,b=e.background;b?b.isColor&&(m.color.copy(b),e.background=null,p=!0):(m.color.copy(tE),p=!0);for(let w=0;w<6;w++){let S=w%3;S===0?(c.up.set(0,l[w],0),c.position.set(s.x,s.y,s.z),c.lookAt(s.x+u[w],s.y,s.z)):S===1?(c.up.set(0,0,l[w]),c.position.set(s.x,s.y,s.z),c.lookAt(s.x,s.y+u[w],s.z)):(c.up.set(0,l[w],0),c.position.set(s.x,s.y,s.z),c.lookAt(s.x,s.y,s.z+u[w]));let D=this._cubeSize;va(r,S*D,w>2?D:0,D,D),f.setRenderTarget(r),p&&f.render(x,c),f.render(e,c)}f.toneMapping=h,f.autoClear=d,e.background=b}_textureToCubeUV(e,t){let i=this._renderer,r=e.mapping===ts||e.mapping===zs;r?(this._cubemapMaterial===null&&(this._cubemapMaterial=rE()),this._cubemapMaterial.uniforms.flipEnvMap.value=e.isRenderTargetTexture===!1?-1:1):this._equirectMaterial===null&&(this._equirectMaterial=iE());let s=r?this._cubemapMaterial:this._equirectMaterial,o=this._lodMeshes[0];o.material=s;let a=s.uniforms;a.envMap.value=e;let c=this._cubeSize;va(t,0,0,3*c,2*c),i.setRenderTarget(t),i.render(o,rl)}_applyPMREM(e){let t=this._renderer,i=t.autoClear;t.autoClear=!1;let r=this._lodMeshes.length;for(let s=1;s<r;s++)this._applyGGXFilter(e,s-1,s);t.autoClear=i}_applyGGXFilter(e,t,i){let r=this._renderer,s=this._pingPongRenderTarget,o=this._ggxMaterial,a=this._lodMeshes[i];a.material=o;let c=o.uniforms,l=i/(this._lodMeshes.length-1),u=t/(this._lodMeshes.length-1),f=Math.sqrt(l*l-u*u),d=0+l*1.25,h=f*d,{_lodMax:g}=this,x=this._sizeLods[i],m=3*x*(i>g-ss?i-g+ss:0),p=4*(this._cubeSize-x);c.envMap.value=e.texture,c.roughness.value=h,c.mipInt.value=g-t,va(s,m,p,3*x,2*x),r.setRenderTarget(s),r.render(a,rl),c.envMap.value=s.texture,c.roughness.value=0,c.mipInt.value=g-i,va(e,m,p,3*x,2*x),r.setRenderTarget(e),r.render(a,rl)}_blur(e,t,i,r,s){let o=this._pingPongRenderTarget;this._halfBlur(e,o,t,i,r,"latitudinal",s),this._halfBlur(o,e,i,i,r,"longitudinal",s)}_halfBlur(e,t,i,r,s,o,a){let c=this._renderer,l=this._blurMaterial;o!=="latitudinal"&&o!=="longitudinal"&&Le("blur direction must be either latitudinal or longitudinal!");let u=3,f=this._lodMeshes[r];f.material=l;let d=l.uniforms,h=this._sizeLods[i]-1,g=isFinite(s)?Math.PI/(2*h):2*Math.PI/(2*js-1),x=s/g,m=isFinite(s)?1+Math.floor(u*x):js;m>js&&Oe(`sigmaRadians, ${s}, is too large and will clip, as it requested ${m} samples when the maximum is set to ${js}`);let p=[],b=0;for(let A=0;A<js;++A){let y=A/x,C=Math.exp(-y*y/2);p.push(C),A===0?b+=C:A<m&&(b+=2*C)}for(let A=0;A<p.length;A++)p[A]=p[A]/b;d.envMap.value=e.texture,d.samples.value=m,d.weights.value=p,d.latitudinal.value=o==="latitudinal",a&&(d.poleAxis.value=a);let{_lodMax:w}=this;d.dTheta.value=g,d.mipInt.value=w-i;let S=this._sizeLods[r],D=3*S*(r>w-ss?r-w+ss:0),E=4*(this._cubeSize-S);va(t,D,E,3*S,2*S),c.setRenderTarget(t),c.render(f,rl)}};function zF(n){let e=[],t=[],i=[],r=n,s=n-ss+1+eE.length;for(let o=0;o<s;o++){let a=Math.pow(2,r);e.push(a);let c=1/a;o>n-ss?c=eE[o-n+ss-1]:o===0&&(c=0),t.push(c);let l=1/(a-2),u=-l,f=1+l,d=[u,u,f,u,f,f,u,u,f,f,u,f],h=6,g=6,x=3,m=2,p=1,b=new Float32Array(x*g*h),w=new Float32Array(m*g*h),S=new Float32Array(p*g*h);for(let E=0;E<h;E++){let A=E%3*2/3-1,y=E>2?0:-1,C=[A,y,0,A+2/3,y,0,A+2/3,y+1,0,A,y,0,A+2/3,y+1,0,A,y+1,0];b.set(C,x*g*E),w.set(d,m*g*E);let P=[E,E,E,E,E,E];S.set(P,p*g*E)}let D=new Tn;D.setAttribute("position",new Cn(b,x)),D.setAttribute("uv",new Cn(w,m)),D.setAttribute("faceIndex",new Cn(S,p)),i.push(new tn(D,null)),r>ss&&r--}return{lodMeshes:i,sizeLods:e,sigmas:t}}function nE(n,e,t){let i=new qn(n,e,t);return i.texture.mapping=Yc,i.texture.name="PMREM.cubeUv",i.scissorTest=!0,i}function va(n,e,t,i,r){n.viewport.set(e,t,i,r),n.scissor.set(e,t,i,r)}function GF(n,e,t){return new Xn({name:"PMREMGGXConvolution",defines:{GGX_SAMPLES:VF,CUBEUV_TEXEL_WIDTH:1/e,CUBEUV_TEXEL_HEIGHT:1/t,CUBEUV_MAX_MIP:`${n}.0`},uniforms:{envMap:{value:null},roughness:{value:0},mipInt:{value:0}},vertexShader:mh(),fragmentShader:`

			precision highp float;
			precision highp int;

			varying vec3 vOutputDirection;

			uniform sampler2D envMap;
			uniform float roughness;
			uniform float mipInt;

			#define ENVMAP_TYPE_CUBE_UV
			#include <cube_uv_reflection_fragment>

			#define PI 3.14159265359

			// Van der Corput radical inverse
			float radicalInverse_VdC(uint bits) {
				bits = (bits << 16u) | (bits >> 16u);
				bits = ((bits & 0x55555555u) << 1u) | ((bits & 0xAAAAAAAAu) >> 1u);
				bits = ((bits & 0x33333333u) << 2u) | ((bits & 0xCCCCCCCCu) >> 2u);
				bits = ((bits & 0x0F0F0F0Fu) << 4u) | ((bits & 0xF0F0F0F0u) >> 4u);
				bits = ((bits & 0x00FF00FFu) << 8u) | ((bits & 0xFF00FF00u) >> 8u);
				return float(bits) * 2.3283064365386963e-10; // / 0x100000000
			}

			// Hammersley sequence
			vec2 hammersley(uint i, uint N) {
				return vec2(float(i) / float(N), radicalInverse_VdC(i));
			}

			// GGX VNDF importance sampling (Eric Heitz 2018)
			// "Sampling the GGX Distribution of Visible Normals"
			// https://jcgt.org/published/0007/04/01/
			vec3 importanceSampleGGX_VNDF(vec2 Xi, vec3 V, float roughness) {
				float alpha = roughness * roughness;

				// Section 4.1: Orthonormal basis
				vec3 T1 = vec3(1.0, 0.0, 0.0);
				vec3 T2 = cross(V, T1);

				// Section 4.2: Parameterization of projected area
				float r = sqrt(Xi.x);
				float phi = 2.0 * PI * Xi.y;
				float t1 = r * cos(phi);
				float t2 = r * sin(phi);
				float s = 0.5 * (1.0 + V.z);
				t2 = (1.0 - s) * sqrt(1.0 - t1 * t1) + s * t2;

				// Section 4.3: Reprojection onto hemisphere
				vec3 Nh = t1 * T1 + t2 * T2 + sqrt(max(0.0, 1.0 - t1 * t1 - t2 * t2)) * V;

				// Section 3.4: Transform back to ellipsoid configuration
				return normalize(vec3(alpha * Nh.x, alpha * Nh.y, max(0.0, Nh.z)));
			}

			void main() {
				vec3 N = normalize(vOutputDirection);
				vec3 V = N; // Assume view direction equals normal for pre-filtering

				vec3 prefilteredColor = vec3(0.0);
				float totalWeight = 0.0;

				// For very low roughness, just sample the environment directly
				if (roughness < 0.001) {
					gl_FragColor = vec4(bilinearCubeUV(envMap, N, mipInt), 1.0);
					return;
				}

				// Tangent space basis for VNDF sampling
				vec3 up = abs(N.z) < 0.999 ? vec3(0.0, 0.0, 1.0) : vec3(1.0, 0.0, 0.0);
				vec3 tangent = normalize(cross(up, N));
				vec3 bitangent = cross(N, tangent);

				for(uint i = 0u; i < uint(GGX_SAMPLES); i++) {
					vec2 Xi = hammersley(i, uint(GGX_SAMPLES));

					// For PMREM, V = N, so in tangent space V is always (0, 0, 1)
					vec3 H_tangent = importanceSampleGGX_VNDF(Xi, vec3(0.0, 0.0, 1.0), roughness);

					// Transform H back to world space
					vec3 H = normalize(tangent * H_tangent.x + bitangent * H_tangent.y + N * H_tangent.z);
					vec3 L = normalize(2.0 * dot(V, H) * H - V);

					float NdotL = max(dot(N, L), 0.0);

					if(NdotL > 0.0) {
						// Sample environment at fixed mip level
						// VNDF importance sampling handles the distribution filtering
						vec3 sampleColor = bilinearCubeUV(envMap, L, mipInt);

						// Weight by NdotL for the split-sum approximation
						// VNDF PDF naturally accounts for the visible microfacet distribution
						prefilteredColor += sampleColor * NdotL;
						totalWeight += NdotL;
					}
				}

				if (totalWeight > 0.0) {
					prefilteredColor = prefilteredColor / totalWeight;
				}

				gl_FragColor = vec4(prefilteredColor, 1.0);
			}
		`,blending:ji,depthTest:!1,depthWrite:!1})}function jF(n,e,t){let i=new Float32Array(js),r=new k(0,1,0);return new Xn({name:"SphericalGaussianBlur",defines:{n:js,CUBEUV_TEXEL_WIDTH:1/e,CUBEUV_TEXEL_HEIGHT:1/t,CUBEUV_MAX_MIP:`${n}.0`},uniforms:{envMap:{value:null},samples:{value:1},weights:{value:i},latitudinal:{value:!1},dTheta:{value:0},mipInt:{value:0},poleAxis:{value:r}},vertexShader:mh(),fragmentShader:`

			precision mediump float;
			precision mediump int;

			varying vec3 vOutputDirection;

			uniform sampler2D envMap;
			uniform int samples;
			uniform float weights[ n ];
			uniform bool latitudinal;
			uniform float dTheta;
			uniform float mipInt;
			uniform vec3 poleAxis;

			#define ENVMAP_TYPE_CUBE_UV
			#include <cube_uv_reflection_fragment>

			vec3 getSample( float theta, vec3 axis ) {

				float cosTheta = cos( theta );
				// Rodrigues' axis-angle rotation
				vec3 sampleDirection = vOutputDirection * cosTheta
					+ cross( axis, vOutputDirection ) * sin( theta )
					+ axis * dot( axis, vOutputDirection ) * ( 1.0 - cosTheta );

				return bilinearCubeUV( envMap, sampleDirection, mipInt );

			}

			void main() {

				vec3 axis = latitudinal ? poleAxis : cross( poleAxis, vOutputDirection );

				if ( all( equal( axis, vec3( 0.0 ) ) ) ) {

					axis = vec3( vOutputDirection.z, 0.0, - vOutputDirection.x );

				}

				axis = normalize( axis );

				gl_FragColor = vec4( 0.0, 0.0, 0.0, 1.0 );
				gl_FragColor.rgb += weights[ 0 ] * getSample( 0.0, axis );

				for ( int i = 1; i < n; i++ ) {

					if ( i >= samples ) {

						break;

					}

					float theta = dTheta * float( i );
					gl_FragColor.rgb += weights[ i ] * getSample( -1.0 * theta, axis );
					gl_FragColor.rgb += weights[ i ] * getSample( theta, axis );

				}

			}
		`,blending:ji,depthTest:!1,depthWrite:!1})}function iE(){return new Xn({name:"EquirectangularToCubeUV",uniforms:{envMap:{value:null}},vertexShader:mh(),fragmentShader:`

			precision mediump float;
			precision mediump int;

			varying vec3 vOutputDirection;

			uniform sampler2D envMap;

			#include <common>

			void main() {

				vec3 outputDirection = normalize( vOutputDirection );
				vec2 uv = equirectUv( outputDirection );

				gl_FragColor = vec4( texture2D ( envMap, uv ).rgb, 1.0 );

			}
		`,blending:ji,depthTest:!1,depthWrite:!1})}function rE(){return new Xn({name:"CubemapToCubeUV",uniforms:{envMap:{value:null},flipEnvMap:{value:-1}},vertexShader:mh(),fragmentShader:`

			precision mediump float;
			precision mediump int;

			uniform float flipEnvMap;

			varying vec3 vOutputDirection;

			uniform samplerCube envMap;

			void main() {

				gl_FragColor = textureCube( envMap, vec3( flipEnvMap * vOutputDirection.x, vOutputDirection.yz ) );

			}
		`,blending:ji,depthTest:!1,depthWrite:!1})}function mh(){return`

		precision mediump float;
		precision mediump int;

		attribute float faceIndex;

		varying vec3 vOutputDirection;

		// RH coordinate system; PMREM face-indexing convention
		vec3 getDirection( vec2 uv, float face ) {

			uv = 2.0 * uv - 1.0;

			vec3 direction = vec3( uv, 1.0 );

			if ( face == 0.0 ) {

				direction = direction.zyx; // ( 1, v, u ) pos x

			} else if ( face == 1.0 ) {

				direction = direction.xzy;
				direction.xz *= -1.0; // ( -u, 1, -v ) pos y

			} else if ( face == 2.0 ) {

				direction.x *= -1.0; // ( -u, v, 1 ) pos z

			} else if ( face == 3.0 ) {

				direction = direction.zyx;
				direction.xz *= -1.0; // ( -1, v, -u ) neg x

			} else if ( face == 4.0 ) {

				direction = direction.xzy;
				direction.xy *= -1.0; // ( -u, -1, v ) neg y

			} else if ( face == 5.0 ) {

				direction.z *= -1.0; // ( u, v, -1 ) neg z

			}

			return direction;

		}

		void main() {

			vOutputDirection = getDirection( uv, faceIndex );
			gl_Position = vec4( position, 1.0 );

		}
	`}var hh=class extends qn{constructor(e=1,t={}){super(e,e,t),this.isWebGLCubeRenderTarget=!0;let i={width:e,height:e,depth:1},r=[i,i,i,i,i,i];this.texture=new Vc(r),this._setTextureOptions(t),this.texture.isRenderTargetTexture=!0}fromEquirectangularTexture(e,t){this.texture.type=t.type,this.texture.colorSpace=t.colorSpace,this.texture.generateMipmaps=t.generateMipmaps,this.texture.minFilter=t.minFilter,this.texture.magFilter=t.magFilter;let i={uniforms:{tEquirect:{value:null}},vertexShader:`

				varying vec3 vWorldDirection;

				vec3 transformDirection( in vec3 dir, in mat4 matrix ) {

					return normalize( ( matrix * vec4( dir, 0.0 ) ).xyz );

				}

				void main() {

					vWorldDirection = transformDirection( position, modelMatrix );

					#include <begin_vertex>
					#include <project_vertex>

				}
			`,fragmentShader:`

				uniform sampler2D tEquirect;

				varying vec3 vWorldDirection;

				#include <common>

				void main() {

					vec3 direction = normalize( vWorldDirection );

					vec2 sampleUV = equirectUv( direction );

					gl_FragColor = texture2D( tEquirect, sampleUV );

				}
			`},r=new Zr(5,5,5),s=new Xn({name:"CubemapFromEquirect",uniforms:Gs(i.uniforms),vertexShader:i.vertexShader,fragmentShader:i.fragmentShader,side:mn,blending:ji});s.uniforms.tEquirect.value=t;let o=new tn(r,s),a=t.minFilter;return t.minFilter===ns&&(t.minFilter=pn),new _f(1,10,this).update(e,o),t.minFilter=a,o.geometry.dispose(),o.material.dispose(),this}clear(e,t=!0,i=!0,r=!0){let s=e.getRenderTarget();for(let o=0;o<6;o++)e.setRenderTarget(this,o),e.clear(t,i,r);e.setRenderTarget(s)}};function WF(n){let e=new WeakMap,t=new WeakMap,i=null;function r(d,h=!1){return d==null?null:h?o(d):s(d)}function s(d){if(d&&d.isTexture){let h=d.mapping;if(h===bf||h===Sf)if(e.has(d)){let g=e.get(d).texture;return a(g,d.mapping)}else{let g=d.image;if(g&&g.height>0){let x=new hh(g.height);return x.fromEquirectangularTexture(n,d),e.set(d,x),d.addEventListener("dispose",l),a(x.texture,d.mapping)}else return null}}return d}function o(d){if(d&&d.isTexture){let h=d.mapping,g=h===bf||h===Sf,x=h===ts||h===zs;if(g||x){let m=t.get(d),p=m!==void 0?m.texture.pmremVersion:0;if(d.isRenderTargetTexture&&d.pmremVersion!==p)return i===null&&(i=new fh(n)),m=g?i.fromEquirectangular(d,m):i.fromCubemap(d,m),m.texture.pmremVersion=d.pmremVersion,t.set(d,m),m.texture;if(m!==void 0)return m.texture;{let b=d.image;return g&&b&&b.height>0||x&&b&&c(b)?(i===null&&(i=new fh(n)),m=g?i.fromEquirectangular(d):i.fromCubemap(d),m.texture.pmremVersion=d.pmremVersion,t.set(d,m),d.addEventListener("dispose",u),m.texture):null}}}return d}function a(d,h){return h===bf?d.mapping=ts:h===Sf&&(d.mapping=zs),d}function c(d){let h=0,g=6;for(let x=0;x<g;x++)d[x]!==void 0&&h++;return h===g}function l(d){let h=d.target;h.removeEventListener("dispose",l);let g=e.get(h);g!==void 0&&(e.delete(h),g.dispose())}function u(d){let h=d.target;h.removeEventListener("dispose",u);let g=t.get(h);g!==void 0&&(t.delete(h),g.dispose())}function f(){e=new WeakMap,t=new WeakMap,i!==null&&(i.dispose(),i=null)}return{get:r,dispose:f}}function $F(n){let e={};function t(i){if(e[i]!==void 0)return e[i];let r=n.getExtension(i);return e[i]=r,r}return{has:function(i){return t(i)!==null},init:function(){t("EXT_color_buffer_float"),t("WEBGL_clip_cull_distance"),t("OES_texture_float_linear"),t("EXT_color_buffer_half_float"),t("WEBGL_multisampled_render_to_texture"),t("WEBGL_render_shared_exponent")},get:function(i){let r=t(i);return r===null&&Qd("WebGLRenderer: "+i+" extension not supported."),r}}}function qF(n,e,t,i){let r={},s=new WeakMap;function o(f){let d=f.target;d.index!==null&&e.remove(d.index);for(let g in d.attributes)e.remove(d.attributes[g]);d.removeEventListener("dispose",o),delete r[d.id];let h=s.get(d);h&&(e.remove(h),s.delete(d)),i.releaseStatesOfGeometry(d),d.isInstancedBufferGeometry===!0&&delete d._maxInstanceCount,t.memory.geometries--}function a(f,d){return r[d.id]===!0||(d.addEventListener("dispose",o),r[d.id]=!0,t.memory.geometries++),d}function c(f){let d=f.attributes;for(let h in d)e.update(d[h],n.ARRAY_BUFFER)}function l(f){let d=[],h=f.index,g=f.attributes.position,x=0;if(g===void 0)return;if(h!==null){let b=h.array;x=h.version;for(let w=0,S=b.length;w<S;w+=3){let D=b[w+0],E=b[w+1],A=b[w+2];d.push(D,E,E,A,A,D)}}else{let b=g.array;x=g.version;for(let w=0,S=b.length/3-1;w<S;w+=3){let D=w+0,E=w+1,A=w+2;d.push(D,E,E,A,A,D)}}let m=new(g.count>=65535?Uc:kc)(d,1);m.version=x;let p=s.get(f);p&&e.remove(p),s.set(f,m)}function u(f){let d=s.get(f);if(d){let h=f.index;h!==null&&d.version<h.version&&l(f)}else l(f);return s.get(f)}return{get:a,update:c,getWireframeAttribute:u}}function XF(n,e,t){let i;function r(f){i=f}let s,o;function a(f){s=f.type,o=f.bytesPerElement}function c(f,d){n.drawElements(i,d,s,f*o),t.update(d,i,1)}function l(f,d,h){h!==0&&(n.drawElementsInstanced(i,d,s,f*o,h),t.update(d,i,h))}function u(f,d,h){if(h===0)return;e.get("WEBGL_multi_draw").multiDrawElementsWEBGL(i,d,0,s,f,0,h);let x=0;for(let m=0;m<h;m++)x+=d[m];t.update(x,i,1)}this.setMode=r,this.setIndex=a,this.render=c,this.renderInstances=l,this.renderMultiDraw=u}function YF(n){let e={geometries:0,textures:0},t={frame:0,calls:0,triangles:0,points:0,lines:0};function i(s,o,a){switch(t.calls++,o){case n.TRIANGLES:t.triangles+=a*(s/3);break;case n.LINES:t.lines+=a*(s/2);break;case n.LINE_STRIP:t.lines+=a*(s-1);break;case n.LINE_LOOP:t.lines+=a*s;break;case n.POINTS:t.points+=a*s;break;default:Le("WebGLInfo: Unknown draw mode:",o);break}}function r(){t.calls=0,t.triangles=0,t.points=0,t.lines=0}return{memory:e,render:t,programs:null,autoReset:!0,reset:r,update:i}}function ZF(n,e,t){let i=new WeakMap,r=new kt;function s(o,a,c){let l=o.morphTargetInfluences,u=a.morphAttributes.position||a.morphAttributes.normal||a.morphAttributes.color,f=u!==void 0?u.length:0,d=i.get(a);if(d===void 0||d.count!==f){let P=function(){y.dispose(),i.delete(a),a.removeEventListener("dispose",P)};var h=P;d!==void 0&&d.texture.dispose();let g=a.morphAttributes.position!==void 0,x=a.morphAttributes.normal!==void 0,m=a.morphAttributes.color!==void 0,p=a.morphAttributes.position||[],b=a.morphAttributes.normal||[],w=a.morphAttributes.color||[],S=0;g===!0&&(S=1),x===!0&&(S=2),m===!0&&(S=3);let D=a.attributes.position.count*S,E=1;D>e.maxTextureSize&&(E=Math.ceil(D/e.maxTextureSize),D=e.maxTextureSize);let A=new Float32Array(D*E*4*f),y=new Pc(A,D,E,f);y.type=wi,y.needsUpdate=!0;let C=S*4;for(let T=0;T<f;T++){let F=p[T],G=b[T],W=w[T],N=D*E*4*T;for(let H=0;H<F.count;H++){let U=H*C;g===!0&&(r.fromBufferAttribute(F,H),A[N+U+0]=r.x,A[N+U+1]=r.y,A[N+U+2]=r.z,A[N+U+3]=0),x===!0&&(r.fromBufferAttribute(G,H),A[N+U+4]=r.x,A[N+U+5]=r.y,A[N+U+6]=r.z,A[N+U+7]=0),m===!0&&(r.fromBufferAttribute(W,H),A[N+U+8]=r.x,A[N+U+9]=r.y,A[N+U+10]=r.z,A[N+U+11]=W.itemSize===4?r.w:1)}}d={count:f,texture:y,size:new gt(D,E)},i.set(a,d),a.addEventListener("dispose",P)}if(o.isInstancedMesh===!0&&o.morphTexture!==null)c.getUniforms().setValue(n,"morphTexture",o.morphTexture,t);else{let g=0;for(let m=0;m<l.length;m++)g+=l[m];let x=a.morphTargetsRelative?1:1-g;c.getUniforms().setValue(n,"morphTargetBaseInfluence",x),c.getUniforms().setValue(n,"morphTargetInfluences",l)}c.getUniforms().setValue(n,"morphTargetsTexture",d.texture,t),c.getUniforms().setValue(n,"morphTargetsTextureSize",d.size)}return{update:s}}function JF(n,e,t,i,r){let s=new WeakMap;function o(l){let u=r.render.frame,f=l.geometry,d=e.get(l,f);if(s.get(d)!==u&&(e.update(d),s.set(d,u)),l.isInstancedMesh&&(l.hasEventListener("dispose",c)===!1&&l.addEventListener("dispose",c),s.get(l)!==u&&(t.update(l.instanceMatrix,n.ARRAY_BUFFER),l.instanceColor!==null&&t.update(l.instanceColor,n.ARRAY_BUFFER),s.set(l,u))),l.isSkinnedMesh){let h=l.skeleton;s.get(h)!==u&&(h.update(),s.set(h,u))}return d}function a(){s=new WeakMap}function c(l){let u=l.target;u.removeEventListener("dispose",c),i.releaseStatesOfObject(u),t.remove(u.instanceMatrix),u.instanceColor!==null&&t.remove(u.instanceColor)}return{update:o,dispose:a}}var KF={[qv]:"LINEAR_TONE_MAPPING",[Xv]:"REINHARD_TONE_MAPPING",[Yv]:"CINEON_TONE_MAPPING",[Zv]:"ACES_FILMIC_TONE_MAPPING",[Kv]:"AGX_TONE_MAPPING",[Qv]:"NEUTRAL_TONE_MAPPING",[Jv]:"CUSTOM_TONE_MAPPING"};function QF(n,e,t,i,r){let s=new qn(e,t,{type:n,depthBuffer:i,stencilBuffer:r,depthTexture:i?new br(e,t):void 0}),o=new qn(e,t,{type:Wi,depthBuffer:!1,stencilBuffer:!1}),a=new Tn;a.setAttribute("position",new cn([-1,3,0,-1,-1,0,3,-1,0],3)),a.setAttribute("uv",new cn([0,2,0,0,2,0],2));let c=new af({uniforms:{tDiffuse:{value:null}},vertexShader:`
			precision highp float;

			uniform mat4 modelViewMatrix;
			uniform mat4 projectionMatrix;

			attribute vec3 position;
			attribute vec2 uv;

			varying vec2 vUv;

			void main() {
				vUv = uv;
				gl_Position = projectionMatrix * modelViewMatrix * vec4( position, 1.0 );
			}`,fragmentShader:`
			precision highp float;

			uniform sampler2D tDiffuse;

			varying vec2 vUv;

			#include <tonemapping_pars_fragment>
			#include <colorspace_pars_fragment>

			void main() {
				gl_FragColor = texture2D( tDiffuse, vUv );

				#ifdef LINEAR_TONE_MAPPING
					gl_FragColor.rgb = LinearToneMapping( gl_FragColor.rgb );
				#elif defined( REINHARD_TONE_MAPPING )
					gl_FragColor.rgb = ReinhardToneMapping( gl_FragColor.rgb );
				#elif defined( CINEON_TONE_MAPPING )
					gl_FragColor.rgb = CineonToneMapping( gl_FragColor.rgb );
				#elif defined( ACES_FILMIC_TONE_MAPPING )
					gl_FragColor.rgb = ACESFilmicToneMapping( gl_FragColor.rgb );
				#elif defined( AGX_TONE_MAPPING )
					gl_FragColor.rgb = AgXToneMapping( gl_FragColor.rgb );
				#elif defined( NEUTRAL_TONE_MAPPING )
					gl_FragColor.rgb = NeutralToneMapping( gl_FragColor.rgb );
				#elif defined( CUSTOM_TONE_MAPPING )
					gl_FragColor.rgb = CustomToneMapping( gl_FragColor.rgb );
				#endif

				#ifdef SRGB_TRANSFER
					gl_FragColor = sRGBTransferOETF( gl_FragColor );
				#endif
			}`,depthTest:!1,depthWrite:!1}),l=new tn(a,c),u=new ha(-1,1,1,-1,0,1),f=null,d=null,h=!1,g,x=null,m=[],p=!1;this.setSize=function(b,w){s.setSize(b,w),o.setSize(b,w);for(let S=0;S<m.length;S++){let D=m[S];D.setSize&&D.setSize(b,w)}},this.setEffects=function(b){m=b,p=m.length>0&&m[0].isRenderPass===!0;let w=s.width,S=s.height;for(let D=0;D<m.length;D++){let E=m[D];E.setSize&&E.setSize(w,S)}},this.begin=function(b,w){if(h||b.toneMapping===Si&&m.length===0)return!1;if(x=w,w!==null){let S=w.width,D=w.height;(s.width!==S||s.height!==D)&&this.setSize(S,D)}return p===!1&&b.setRenderTarget(s),g=b.toneMapping,b.toneMapping=Si,!0},this.hasRenderPass=function(){return p},this.end=function(b,w){b.toneMapping=g,h=!0;let S=s,D=o;for(let E=0;E<m.length;E++){let A=m[E];if(A.enabled!==!1&&(A.render(b,D,S,w),A.needsSwap!==!1)){let y=S;S=D,D=y}}if(f!==b.outputColorSpace||d!==b.toneMapping){f=b.outputColorSpace,d=b.toneMapping,c.defines={},at.getTransfer(f)===xt&&(c.defines.SRGB_TRANSFER="");let E=KF[d];E&&(c.defines[E]=""),c.needsUpdate=!0}c.uniforms.tDiffuse.value=S.texture,b.setRenderTarget(x),b.render(l,u),x=null,h=!1},this.isCompositing=function(){return h},this.dispose=function(){s.depthTexture&&s.depthTexture.dispose(),s.dispose(),o.dispose(),a.dispose(),c.dispose()}}var EE=new Er,_y=new br(1,1),wE=new Pc,CE=new rf,TE=new Vc,sE=[],oE=[],aE=new Float32Array(16),cE=new Float32Array(9),lE=new Float32Array(4);function _a(n,e,t){let i=n[0];if(i<=0||i>0)return n;let r=e*t,s=sE[r];if(s===void 0&&(s=new Float32Array(r),sE[r]=s),e!==0){i.toArray(s,0);for(let o=1,a=0;o!==e;++o)a+=t,n[o].toArray(s,a)}return s}function nn(n,e){if(n.length!==e.length)return!1;for(let t=0,i=n.length;t<i;t++)if(n[t]!==e[t])return!1;return!0}function rn(n,e){for(let t=0,i=e.length;t<i;t++)n[t]=e[t]}function gh(n,e){let t=oE[e];t===void 0&&(t=new Int32Array(e),oE[e]=t);for(let i=0;i!==e;++i)t[i]=n.allocateTextureUnit();return t}function eL(n,e){let t=this.cache;t[0]!==e&&(n.uniform1f(this.addr,e),t[0]=e)}function tL(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y)&&(n.uniform2f(this.addr,e.x,e.y),t[0]=e.x,t[1]=e.y);else{if(nn(t,e))return;n.uniform2fv(this.addr,e),rn(t,e)}}function nL(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y||t[2]!==e.z)&&(n.uniform3f(this.addr,e.x,e.y,e.z),t[0]=e.x,t[1]=e.y,t[2]=e.z);else if(e.r!==void 0)(t[0]!==e.r||t[1]!==e.g||t[2]!==e.b)&&(n.uniform3f(this.addr,e.r,e.g,e.b),t[0]=e.r,t[1]=e.g,t[2]=e.b);else{if(nn(t,e))return;n.uniform3fv(this.addr,e),rn(t,e)}}function iL(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y||t[2]!==e.z||t[3]!==e.w)&&(n.uniform4f(this.addr,e.x,e.y,e.z,e.w),t[0]=e.x,t[1]=e.y,t[2]=e.z,t[3]=e.w);else{if(nn(t,e))return;n.uniform4fv(this.addr,e),rn(t,e)}}function rL(n,e){let t=this.cache,i=e.elements;if(i===void 0){if(nn(t,e))return;n.uniformMatrix2fv(this.addr,!1,e),rn(t,e)}else{if(nn(t,i))return;lE.set(i),n.uniformMatrix2fv(this.addr,!1,lE),rn(t,i)}}function sL(n,e){let t=this.cache,i=e.elements;if(i===void 0){if(nn(t,e))return;n.uniformMatrix3fv(this.addr,!1,e),rn(t,e)}else{if(nn(t,i))return;cE.set(i),n.uniformMatrix3fv(this.addr,!1,cE),rn(t,i)}}function oL(n,e){let t=this.cache,i=e.elements;if(i===void 0){if(nn(t,e))return;n.uniformMatrix4fv(this.addr,!1,e),rn(t,e)}else{if(nn(t,i))return;aE.set(i),n.uniformMatrix4fv(this.addr,!1,aE),rn(t,i)}}function aL(n,e){let t=this.cache;t[0]!==e&&(n.uniform1i(this.addr,e),t[0]=e)}function cL(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y)&&(n.uniform2i(this.addr,e.x,e.y),t[0]=e.x,t[1]=e.y);else{if(nn(t,e))return;n.uniform2iv(this.addr,e),rn(t,e)}}function lL(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y||t[2]!==e.z)&&(n.uniform3i(this.addr,e.x,e.y,e.z),t[0]=e.x,t[1]=e.y,t[2]=e.z);else{if(nn(t,e))return;n.uniform3iv(this.addr,e),rn(t,e)}}function uL(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y||t[2]!==e.z||t[3]!==e.w)&&(n.uniform4i(this.addr,e.x,e.y,e.z,e.w),t[0]=e.x,t[1]=e.y,t[2]=e.z,t[3]=e.w);else{if(nn(t,e))return;n.uniform4iv(this.addr,e),rn(t,e)}}function dL(n,e){let t=this.cache;t[0]!==e&&(n.uniform1ui(this.addr,e),t[0]=e)}function fL(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y)&&(n.uniform2ui(this.addr,e.x,e.y),t[0]=e.x,t[1]=e.y);else{if(nn(t,e))return;n.uniform2uiv(this.addr,e),rn(t,e)}}function hL(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y||t[2]!==e.z)&&(n.uniform3ui(this.addr,e.x,e.y,e.z),t[0]=e.x,t[1]=e.y,t[2]=e.z);else{if(nn(t,e))return;n.uniform3uiv(this.addr,e),rn(t,e)}}function pL(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y||t[2]!==e.z||t[3]!==e.w)&&(n.uniform4ui(this.addr,e.x,e.y,e.z,e.w),t[0]=e.x,t[1]=e.y,t[2]=e.z,t[3]=e.w);else{if(nn(t,e))return;n.uniform4uiv(this.addr,e),rn(t,e)}}function mL(n,e,t){let i=this.cache,r=t.allocateTextureUnit();i[0]!==r&&(n.uniform1i(this.addr,r),i[0]=r);let s;this.type===n.SAMPLER_2D_SHADOW?(_y.compareFunction=t.isReversedDepthBuffer()?lh:ch,s=_y):s=EE,t.setTexture2D(e||s,r)}function gL(n,e,t){let i=this.cache,r=t.allocateTextureUnit();i[0]!==r&&(n.uniform1i(this.addr,r),i[0]=r),t.setTexture3D(e||CE,r)}function vL(n,e,t){let i=this.cache,r=t.allocateTextureUnit();i[0]!==r&&(n.uniform1i(this.addr,r),i[0]=r),t.setTextureCube(e||TE,r)}function yL(n,e,t){let i=this.cache,r=t.allocateTextureUnit();i[0]!==r&&(n.uniform1i(this.addr,r),i[0]=r),t.setTexture2DArray(e||wE,r)}function _L(n){switch(n){case 5126:return eL;case 35664:return tL;case 35665:return nL;case 35666:return iL;case 35674:return rL;case 35675:return sL;case 35676:return oL;case 5124:case 35670:return aL;case 35667:case 35671:return cL;case 35668:case 35672:return lL;case 35669:case 35673:return uL;case 5125:return dL;case 36294:return fL;case 36295:return hL;case 36296:return pL;case 35678:case 36198:case 36298:case 36306:case 35682:return mL;case 35679:case 36299:case 36307:return gL;case 35680:case 36300:case 36308:case 36293:return vL;case 36289:case 36303:case 36311:case 36292:return yL}}function xL(n,e){n.uniform1fv(this.addr,e)}function ML(n,e){let t=_a(e,this.size,2);n.uniform2fv(this.addr,t)}function bL(n,e){let t=_a(e,this.size,3);n.uniform3fv(this.addr,t)}function SL(n,e){let t=_a(e,this.size,4);n.uniform4fv(this.addr,t)}function EL(n,e){let t=_a(e,this.size,4);n.uniformMatrix2fv(this.addr,!1,t)}function wL(n,e){let t=_a(e,this.size,9);n.uniformMatrix3fv(this.addr,!1,t)}function CL(n,e){let t=_a(e,this.size,16);n.uniformMatrix4fv(this.addr,!1,t)}function TL(n,e){n.uniform1iv(this.addr,e)}function DL(n,e){n.uniform2iv(this.addr,e)}function AL(n,e){n.uniform3iv(this.addr,e)}function IL(n,e){n.uniform4iv(this.addr,e)}function RL(n,e){n.uniform1uiv(this.addr,e)}function NL(n,e){n.uniform2uiv(this.addr,e)}function PL(n,e){n.uniform3uiv(this.addr,e)}function OL(n,e){n.uniform4uiv(this.addr,e)}function FL(n,e,t){let i=this.cache,r=e.length,s=gh(t,r);nn(i,s)||(n.uniform1iv(this.addr,s),rn(i,s));let o;this.type===n.SAMPLER_2D_SHADOW?o=_y:o=EE;for(let a=0;a!==r;++a)t.setTexture2D(e[a]||o,s[a])}function LL(n,e,t){let i=this.cache,r=e.length,s=gh(t,r);nn(i,s)||(n.uniform1iv(this.addr,s),rn(i,s));for(let o=0;o!==r;++o)t.setTexture3D(e[o]||CE,s[o])}function kL(n,e,t){let i=this.cache,r=e.length,s=gh(t,r);nn(i,s)||(n.uniform1iv(this.addr,s),rn(i,s));for(let o=0;o!==r;++o)t.setTextureCube(e[o]||TE,s[o])}function UL(n,e,t){let i=this.cache,r=e.length,s=gh(t,r);nn(i,s)||(n.uniform1iv(this.addr,s),rn(i,s));for(let o=0;o!==r;++o)t.setTexture2DArray(e[o]||wE,s[o])}function BL(n){switch(n){case 5126:return xL;case 35664:return ML;case 35665:return bL;case 35666:return SL;case 35674:return EL;case 35675:return wL;case 35676:return CL;case 5124:case 35670:return TL;case 35667:case 35671:return DL;case 35668:case 35672:return AL;case 35669:case 35673:return IL;case 5125:return RL;case 36294:return NL;case 36295:return PL;case 36296:return OL;case 35678:case 36198:case 36298:case 36306:case 35682:return FL;case 35679:case 36299:case 36307:return LL;case 35680:case 36300:case 36308:case 36293:return kL;case 36289:case 36303:case 36311:case 36292:return UL}}var xy=class{constructor(e,t,i){this.id=e,this.addr=i,this.cache=[],this.type=t.type,this.setValue=_L(t.type)}},My=class{constructor(e,t,i){this.id=e,this.addr=i,this.cache=[],this.type=t.type,this.size=t.size,this.setValue=BL(t.type)}},by=class{constructor(e){this.id=e,this.seq=[],this.map={}}setValue(e,t,i){let r=this.seq;for(let s=0,o=r.length;s!==o;++s){let a=r[s];a.setValue(e,t[a.id],i)}}},vy=/(\w+)(\])?(\[|\.)?/g;function uE(n,e){n.seq.push(e),n.map[e.id]=e}function VL(n,e,t){let i=n.name,r=i.length;for(vy.lastIndex=0;;){let s=vy.exec(i),o=vy.lastIndex,a=s[1],c=s[2]==="]",l=s[3];if(c&&(a=a|0),l===void 0||l==="["&&o+2===r){uE(t,l===void 0?new xy(a,n,e):new My(a,n,e));break}else{let f=t.map[a];f===void 0&&(f=new by(a),uE(t,f)),t=f}}}var ya=class{constructor(e,t){this.seq=[],this.map={};let i=e.getProgramParameter(t,e.ACTIVE_UNIFORMS);for(let o=0;o<i;++o){let a=e.getActiveUniform(t,o),c=e.getUniformLocation(t,a.name);VL(a,c,this)}let r=[],s=[];for(let o of this.seq)o.type===e.SAMPLER_2D_SHADOW||o.type===e.SAMPLER_CUBE_SHADOW||o.type===e.SAMPLER_2D_ARRAY_SHADOW?r.push(o):s.push(o);r.length>0&&(this.seq=r.concat(s))}setValue(e,t,i,r){let s=this.map[t];s!==void 0&&s.setValue(e,i,r)}setOptional(e,t,i){let r=t[i];r!==void 0&&this.setValue(e,i,r)}static upload(e,t,i,r){for(let s=0,o=t.length;s!==o;++s){let a=t[s],c=i[a.id];c.needsUpdate!==!1&&a.setValue(e,c.value,r)}}static seqWithValue(e,t){let i=[];for(let r=0,s=e.length;r!==s;++r){let o=e[r];o.id in t&&i.push(o)}return i}};function dE(n,e,t){let i=n.createShader(e);return n.shaderSource(i,t),n.compileShader(i),i}var HL=37297,zL=0;function GL(n,e){let t=n.split(`
`),i=[],r=Math.max(e-6,0),s=Math.min(e+6,t.length);for(let o=r;o<s;o++){let a=o+1;i.push(`${a===e?">":" "} ${a}: ${t[o]}`)}return i.join(`
`)}var fE=new Be;function jL(n){at._getMatrix(fE,at.workingColorSpace,n);let e=`mat3( ${fE.elements.map(t=>t.toFixed(4))} )`;switch(at.getTransfer(n)){case Rc:return[e,"LinearTransferOETF"];case xt:return[e,"sRGBTransferOETF"];default:return Oe("WebGLProgram: Unsupported color space: ",n),[e,"LinearTransferOETF"]}}function hE(n,e,t){let i=n.getShaderParameter(e,n.COMPILE_STATUS),s=(n.getShaderInfoLog(e)||"").trim();if(i&&s==="")return"";let o=/ERROR: 0:(\d+)/.exec(s);if(o){let a=parseInt(o[1]);return t.toUpperCase()+`

`+s+`

`+GL(n.getShaderSource(e),a)}else return s}function WL(n,e){let t=jL(e);return[`vec4 ${n}( vec4 value ) {`,`	return ${t[1]}( vec4( value.rgb * ${t[0]}, value.a ) );`,"}"].join(`
`)}var $L={[qv]:"Linear",[Xv]:"Reinhard",[Yv]:"Cineon",[Zv]:"ACESFilmic",[Kv]:"AgX",[Qv]:"Neutral",[Jv]:"Custom"};function qL(n,e){let t=$L[e];return t===void 0?(Oe("WebGLProgram: Unsupported toneMapping:",e),"vec3 "+n+"( vec3 color ) { return LinearToneMapping( color ); }"):"vec3 "+n+"( vec3 color ) { return "+t+"ToneMapping( color ); }"}var dh=new k;function XL(){at.getLuminanceCoefficients(dh);let n=dh.x.toFixed(4),e=dh.y.toFixed(4),t=dh.z.toFixed(4);return["float luminance( const in vec3 rgb ) {",`	const vec3 weights = vec3( ${n}, ${e}, ${t} );`,"	return dot( weights, rgb );","}"].join(`
`)}function YL(n){return[n.extensionClipCullDistance?"#extension GL_ANGLE_clip_cull_distance : require":"",n.extensionMultiDraw?"#extension GL_ANGLE_multi_draw : require":""].filter(ol).join(`
`)}function ZL(n){let e=[];for(let t in n){let i=n[t];i!==!1&&e.push("#define "+t+" "+i)}return e.join(`
`)}function JL(n,e){let t={},i=n.getProgramParameter(e,n.ACTIVE_ATTRIBUTES);for(let r=0;r<i;r++){let s=n.getActiveAttrib(e,r),o=s.name,a=1;s.type===n.FLOAT_MAT2&&(a=2),s.type===n.FLOAT_MAT3&&(a=3),s.type===n.FLOAT_MAT4&&(a=4),t[o]={type:s.type,location:n.getAttribLocation(e,o),locationSize:a}}return t}function ol(n){return n!==""}function pE(n,e){let t=e.numSpotLightShadows+e.numSpotLightMaps-e.numSpotLightShadowsWithMaps;return n.replace(/NUM_DIR_LIGHTS/g,e.numDirLights).replace(/NUM_SPOT_LIGHTS/g,e.numSpotLights).replace(/NUM_SPOT_LIGHT_MAPS/g,e.numSpotLightMaps).replace(/NUM_SPOT_LIGHT_COORDS/g,t).replace(/NUM_RECT_AREA_LIGHTS/g,e.numRectAreaLights).replace(/NUM_POINT_LIGHTS/g,e.numPointLights).replace(/NUM_HEMI_LIGHTS/g,e.numHemiLights).replace(/NUM_DIR_LIGHT_SHADOWS/g,e.numDirLightShadows).replace(/NUM_SPOT_LIGHT_SHADOWS_WITH_MAPS/g,e.numSpotLightShadowsWithMaps).replace(/NUM_SPOT_LIGHT_SHADOWS/g,e.numSpotLightShadows).replace(/NUM_POINT_LIGHT_SHADOWS/g,e.numPointLightShadows)}function mE(n,e){return n.replace(/NUM_CLIPPING_PLANES/g,e.numClippingPlanes).replace(/UNION_CLIPPING_PLANES/g,e.numClippingPlanes-e.numClipIntersection)}var KL=/^[ \t]*#include +<([\w\d./]+)>/gm;function Sy(n){return n.replace(KL,e2)}var QL=new Map;function e2(n,e){let t=Je[e];if(t===void 0){let i=QL.get(e);if(i!==void 0)t=Je[i],Oe('WebGLRenderer: Shader chunk "%s" has been deprecated. Use "%s" instead.',e,i);else throw new Error("Can not resolve #include <"+e+">")}return Sy(t)}var t2=/#pragma unroll_loop_start\s+for\s*\(\s*int\s+i\s*=\s*(\d+)\s*;\s*i\s*<\s*(\d+)\s*;\s*i\s*\+\+\s*\)\s*{([\s\S]+?)}\s+#pragma unroll_loop_end/g;function gE(n){return n.replace(t2,n2)}function n2(n,e,t,i){let r="";for(let s=parseInt(e);s<parseInt(t);s++)r+=i.replace(/\[\s*i\s*\]/g,"[ "+s+" ]").replace(/UNROLLED_LOOP_INDEX/g,s);return r}function vE(n){let e=`precision ${n.precision} float;
	precision ${n.precision} int;
	precision ${n.precision} sampler2D;
	precision ${n.precision} samplerCube;
	precision ${n.precision} sampler3D;
	precision ${n.precision} sampler2DArray;
	precision ${n.precision} sampler2DShadow;
	precision ${n.precision} samplerCubeShadow;
	precision ${n.precision} sampler2DArrayShadow;
	precision ${n.precision} isampler2D;
	precision ${n.precision} isampler3D;
	precision ${n.precision} isamplerCube;
	precision ${n.precision} isampler2DArray;
	precision ${n.precision} usampler2D;
	precision ${n.precision} usampler3D;
	precision ${n.precision} usamplerCube;
	precision ${n.precision} usampler2DArray;
	`;return n.precision==="highp"?e+=`
#define HIGH_PRECISION`:n.precision==="mediump"?e+=`
#define MEDIUM_PRECISION`:n.precision==="lowp"&&(e+=`
#define LOW_PRECISION`),e}var i2={[qc]:"SHADOWMAP_TYPE_PCF",[pa]:"SHADOWMAP_TYPE_VSM"};function r2(n){return i2[n.shadowMapType]||"SHADOWMAP_TYPE_BASIC"}var s2={[ts]:"ENVMAP_TYPE_CUBE",[zs]:"ENVMAP_TYPE_CUBE",[Yc]:"ENVMAP_TYPE_CUBE_UV"};function o2(n){return n.envMap===!1?"ENVMAP_TYPE_CUBE":s2[n.envMapMode]||"ENVMAP_TYPE_CUBE"}var a2={[zs]:"ENVMAP_MODE_REFRACTION"};function c2(n){return n.envMap===!1?"ENVMAP_MODE_REFLECTION":a2[n.envMapMode]||"ENVMAP_MODE_REFLECTION"}var l2={[$v]:"ENVMAP_BLENDING_MULTIPLY",[kS]:"ENVMAP_BLENDING_MIX",[US]:"ENVMAP_BLENDING_ADD"};function u2(n){return n.envMap===!1?"ENVMAP_BLENDING_NONE":l2[n.combine]||"ENVMAP_BLENDING_NONE"}function d2(n){let e=n.envMapCubeUVHeight;if(e===null)return null;let t=Math.log2(e)-2,i=1/e;return{texelWidth:1/(3*Math.max(Math.pow(2,t),7*16)),texelHeight:i,maxMip:t}}function f2(n,e,t,i){let r=n.getContext(),s=t.defines,o=t.vertexShader,a=t.fragmentShader,c=r2(t),l=o2(t),u=c2(t),f=u2(t),d=d2(t),h=YL(t),g=ZL(s),x=r.createProgram(),m,p,b=t.glslVersion?"#version "+t.glslVersion+`
`:"";t.isRawShaderMaterial?(m=["#define SHADER_TYPE "+t.shaderType,"#define SHADER_NAME "+t.shaderName,g].filter(ol).join(`
`),m.length>0&&(m+=`
`),p=["#define SHADER_TYPE "+t.shaderType,"#define SHADER_NAME "+t.shaderName,g].filter(ol).join(`
`),p.length>0&&(p+=`
`)):(m=[vE(t),"#define SHADER_TYPE "+t.shaderType,"#define SHADER_NAME "+t.shaderName,g,t.extensionClipCullDistance?"#define USE_CLIP_DISTANCE":"",t.batching?"#define USE_BATCHING":"",t.batchingColor?"#define USE_BATCHING_COLOR":"",t.instancing?"#define USE_INSTANCING":"",t.instancingColor?"#define USE_INSTANCING_COLOR":"",t.instancingMorph?"#define USE_INSTANCING_MORPH":"",t.useFog&&t.fog?"#define USE_FOG":"",t.useFog&&t.fogExp2?"#define FOG_EXP2":"",t.map?"#define USE_MAP":"",t.envMap?"#define USE_ENVMAP":"",t.envMap?"#define "+u:"",t.lightMap?"#define USE_LIGHTMAP":"",t.aoMap?"#define USE_AOMAP":"",t.bumpMap?"#define USE_BUMPMAP":"",t.normalMap?"#define USE_NORMALMAP":"",t.normalMapObjectSpace?"#define USE_NORMALMAP_OBJECTSPACE":"",t.normalMapTangentSpace?"#define USE_NORMALMAP_TANGENTSPACE":"",t.displacementMap?"#define USE_DISPLACEMENTMAP":"",t.emissiveMap?"#define USE_EMISSIVEMAP":"",t.anisotropy?"#define USE_ANISOTROPY":"",t.anisotropyMap?"#define USE_ANISOTROPYMAP":"",t.clearcoatMap?"#define USE_CLEARCOATMAP":"",t.clearcoatRoughnessMap?"#define USE_CLEARCOAT_ROUGHNESSMAP":"",t.clearcoatNormalMap?"#define USE_CLEARCOAT_NORMALMAP":"",t.iridescenceMap?"#define USE_IRIDESCENCEMAP":"",t.iridescenceThicknessMap?"#define USE_IRIDESCENCE_THICKNESSMAP":"",t.specularMap?"#define USE_SPECULARMAP":"",t.specularColorMap?"#define USE_SPECULAR_COLORMAP":"",t.specularIntensityMap?"#define USE_SPECULAR_INTENSITYMAP":"",t.roughnessMap?"#define USE_ROUGHNESSMAP":"",t.metalnessMap?"#define USE_METALNESSMAP":"",t.alphaMap?"#define USE_ALPHAMAP":"",t.alphaHash?"#define USE_ALPHAHASH":"",t.transmission?"#define USE_TRANSMISSION":"",t.transmissionMap?"#define USE_TRANSMISSIONMAP":"",t.thicknessMap?"#define USE_THICKNESSMAP":"",t.sheenColorMap?"#define USE_SHEEN_COLORMAP":"",t.sheenRoughnessMap?"#define USE_SHEEN_ROUGHNESSMAP":"",t.mapUv?"#define MAP_UV "+t.mapUv:"",t.alphaMapUv?"#define ALPHAMAP_UV "+t.alphaMapUv:"",t.lightMapUv?"#define LIGHTMAP_UV "+t.lightMapUv:"",t.aoMapUv?"#define AOMAP_UV "+t.aoMapUv:"",t.emissiveMapUv?"#define EMISSIVEMAP_UV "+t.emissiveMapUv:"",t.bumpMapUv?"#define BUMPMAP_UV "+t.bumpMapUv:"",t.normalMapUv?"#define NORMALMAP_UV "+t.normalMapUv:"",t.displacementMapUv?"#define DISPLACEMENTMAP_UV "+t.displacementMapUv:"",t.metalnessMapUv?"#define METALNESSMAP_UV "+t.metalnessMapUv:"",t.roughnessMapUv?"#define ROUGHNESSMAP_UV "+t.roughnessMapUv:"",t.anisotropyMapUv?"#define ANISOTROPYMAP_UV "+t.anisotropyMapUv:"",t.clearcoatMapUv?"#define CLEARCOATMAP_UV "+t.clearcoatMapUv:"",t.clearcoatNormalMapUv?"#define CLEARCOAT_NORMALMAP_UV "+t.clearcoatNormalMapUv:"",t.clearcoatRoughnessMapUv?"#define CLEARCOAT_ROUGHNESSMAP_UV "+t.clearcoatRoughnessMapUv:"",t.iridescenceMapUv?"#define IRIDESCENCEMAP_UV "+t.iridescenceMapUv:"",t.iridescenceThicknessMapUv?"#define IRIDESCENCE_THICKNESSMAP_UV "+t.iridescenceThicknessMapUv:"",t.sheenColorMapUv?"#define SHEEN_COLORMAP_UV "+t.sheenColorMapUv:"",t.sheenRoughnessMapUv?"#define SHEEN_ROUGHNESSMAP_UV "+t.sheenRoughnessMapUv:"",t.specularMapUv?"#define SPECULARMAP_UV "+t.specularMapUv:"",t.specularColorMapUv?"#define SPECULAR_COLORMAP_UV "+t.specularColorMapUv:"",t.specularIntensityMapUv?"#define SPECULAR_INTENSITYMAP_UV "+t.specularIntensityMapUv:"",t.transmissionMapUv?"#define TRANSMISSIONMAP_UV "+t.transmissionMapUv:"",t.thicknessMapUv?"#define THICKNESSMAP_UV "+t.thicknessMapUv:"",t.vertexTangents&&t.flatShading===!1?"#define USE_TANGENT":"",t.vertexNormals?"#define HAS_NORMAL":"",t.vertexColors?"#define USE_COLOR":"",t.vertexAlphas?"#define USE_COLOR_ALPHA":"",t.vertexUv1s?"#define USE_UV1":"",t.vertexUv2s?"#define USE_UV2":"",t.vertexUv3s?"#define USE_UV3":"",t.pointsUvs?"#define USE_POINTS_UV":"",t.flatShading?"#define FLAT_SHADED":"",t.skinning?"#define USE_SKINNING":"",t.morphTargets?"#define USE_MORPHTARGETS":"",t.morphNormals&&t.flatShading===!1?"#define USE_MORPHNORMALS":"",t.morphColors?"#define USE_MORPHCOLORS":"",t.morphTargetsCount>0?"#define MORPHTARGETS_TEXTURE_STRIDE "+t.morphTextureStride:"",t.morphTargetsCount>0?"#define MORPHTARGETS_COUNT "+t.morphTargetsCount:"",t.doubleSided?"#define DOUBLE_SIDED":"",t.flipSided?"#define FLIP_SIDED":"",t.shadowMapEnabled?"#define USE_SHADOWMAP":"",t.shadowMapEnabled?"#define "+c:"",t.sizeAttenuation?"#define USE_SIZEATTENUATION":"",t.numLightProbes>0?"#define USE_LIGHT_PROBES":"",t.logarithmicDepthBuffer?"#define USE_LOGARITHMIC_DEPTH_BUFFER":"",t.reversedDepthBuffer?"#define USE_REVERSED_DEPTH_BUFFER":"","uniform mat4 modelMatrix;","uniform mat4 modelViewMatrix;","uniform mat4 projectionMatrix;","uniform mat4 viewMatrix;","uniform mat3 normalMatrix;","uniform vec3 cameraPosition;","uniform bool isOrthographic;","#ifdef USE_INSTANCING","	attribute mat4 instanceMatrix;","#endif","#ifdef USE_INSTANCING_COLOR","	attribute vec3 instanceColor;","#endif","#ifdef USE_INSTANCING_MORPH","	uniform sampler2D morphTexture;","#endif","attribute vec3 position;","attribute vec3 normal;","attribute vec2 uv;","#ifdef USE_UV1","	attribute vec2 uv1;","#endif","#ifdef USE_UV2","	attribute vec2 uv2;","#endif","#ifdef USE_UV3","	attribute vec2 uv3;","#endif","#ifdef USE_TANGENT","	attribute vec4 tangent;","#endif","#if defined( USE_COLOR_ALPHA )","	attribute vec4 color;","#elif defined( USE_COLOR )","	attribute vec3 color;","#endif","#ifdef USE_SKINNING","	attribute vec4 skinIndex;","	attribute vec4 skinWeight;","#endif",`
`].filter(ol).join(`
`),p=[vE(t),"#define SHADER_TYPE "+t.shaderType,"#define SHADER_NAME "+t.shaderName,g,t.useFog&&t.fog?"#define USE_FOG":"",t.useFog&&t.fogExp2?"#define FOG_EXP2":"",t.alphaToCoverage?"#define ALPHA_TO_COVERAGE":"",t.map?"#define USE_MAP":"",t.matcap?"#define USE_MATCAP":"",t.envMap?"#define USE_ENVMAP":"",t.envMap?"#define "+l:"",t.envMap?"#define "+u:"",t.envMap?"#define "+f:"",d?"#define CUBEUV_TEXEL_WIDTH "+d.texelWidth:"",d?"#define CUBEUV_TEXEL_HEIGHT "+d.texelHeight:"",d?"#define CUBEUV_MAX_MIP "+d.maxMip+".0":"",t.lightMap?"#define USE_LIGHTMAP":"",t.aoMap?"#define USE_AOMAP":"",t.bumpMap?"#define USE_BUMPMAP":"",t.normalMap?"#define USE_NORMALMAP":"",t.normalMapObjectSpace?"#define USE_NORMALMAP_OBJECTSPACE":"",t.normalMapTangentSpace?"#define USE_NORMALMAP_TANGENTSPACE":"",t.packedNormalMap?"#define USE_PACKED_NORMALMAP":"",t.emissiveMap?"#define USE_EMISSIVEMAP":"",t.anisotropy?"#define USE_ANISOTROPY":"",t.anisotropyMap?"#define USE_ANISOTROPYMAP":"",t.clearcoat?"#define USE_CLEARCOAT":"",t.clearcoatMap?"#define USE_CLEARCOATMAP":"",t.clearcoatRoughnessMap?"#define USE_CLEARCOAT_ROUGHNESSMAP":"",t.clearcoatNormalMap?"#define USE_CLEARCOAT_NORMALMAP":"",t.dispersion?"#define USE_DISPERSION":"",t.iridescence?"#define USE_IRIDESCENCE":"",t.iridescenceMap?"#define USE_IRIDESCENCEMAP":"",t.iridescenceThicknessMap?"#define USE_IRIDESCENCE_THICKNESSMAP":"",t.specularMap?"#define USE_SPECULARMAP":"",t.specularColorMap?"#define USE_SPECULAR_COLORMAP":"",t.specularIntensityMap?"#define USE_SPECULAR_INTENSITYMAP":"",t.roughnessMap?"#define USE_ROUGHNESSMAP":"",t.metalnessMap?"#define USE_METALNESSMAP":"",t.alphaMap?"#define USE_ALPHAMAP":"",t.alphaTest?"#define USE_ALPHATEST":"",t.alphaHash?"#define USE_ALPHAHASH":"",t.sheen?"#define USE_SHEEN":"",t.sheenColorMap?"#define USE_SHEEN_COLORMAP":"",t.sheenRoughnessMap?"#define USE_SHEEN_ROUGHNESSMAP":"",t.transmission?"#define USE_TRANSMISSION":"",t.transmissionMap?"#define USE_TRANSMISSIONMAP":"",t.thicknessMap?"#define USE_THICKNESSMAP":"",t.vertexTangents&&t.flatShading===!1?"#define USE_TANGENT":"",t.vertexColors||t.instancingColor?"#define USE_COLOR":"",t.vertexAlphas||t.batchingColor?"#define USE_COLOR_ALPHA":"",t.vertexUv1s?"#define USE_UV1":"",t.vertexUv2s?"#define USE_UV2":"",t.vertexUv3s?"#define USE_UV3":"",t.pointsUvs?"#define USE_POINTS_UV":"",t.gradientMap?"#define USE_GRADIENTMAP":"",t.flatShading?"#define FLAT_SHADED":"",t.doubleSided?"#define DOUBLE_SIDED":"",t.flipSided?"#define FLIP_SIDED":"",t.shadowMapEnabled?"#define USE_SHADOWMAP":"",t.shadowMapEnabled?"#define "+c:"",t.premultipliedAlpha?"#define PREMULTIPLIED_ALPHA":"",t.numLightProbes>0?"#define USE_LIGHT_PROBES":"",t.numLightProbeGrids>0?"#define USE_LIGHT_PROBES_GRID":"",t.decodeVideoTexture?"#define DECODE_VIDEO_TEXTURE":"",t.decodeVideoTextureEmissive?"#define DECODE_VIDEO_TEXTURE_EMISSIVE":"",t.logarithmicDepthBuffer?"#define USE_LOGARITHMIC_DEPTH_BUFFER":"",t.reversedDepthBuffer?"#define USE_REVERSED_DEPTH_BUFFER":"","uniform mat4 viewMatrix;","uniform vec3 cameraPosition;","uniform bool isOrthographic;",t.toneMapping!==Si?"#define TONE_MAPPING":"",t.toneMapping!==Si?Je.tonemapping_pars_fragment:"",t.toneMapping!==Si?qL("toneMapping",t.toneMapping):"",t.dithering?"#define DITHERING":"",t.opaque?"#define OPAQUE":"",Je.colorspace_pars_fragment,WL("linearToOutputTexel",t.outputColorSpace),XL(),t.useDepthPacking?"#define DEPTH_PACKING "+t.depthPacking:"",`
`].filter(ol).join(`
`)),o=Sy(o),o=pE(o,t),o=mE(o,t),a=Sy(a),a=pE(a,t),a=mE(a,t),o=gE(o),a=gE(a),t.isRawShaderMaterial!==!0&&(b=`#version 300 es
`,m=[h,"#define attribute in","#define varying out","#define texture2D texture"].join(`
`)+`
`+m,p=["#define varying in",t.glslVersion===ay?"":"layout(location = 0) out highp vec4 pc_fragColor;",t.glslVersion===ay?"":"#define gl_FragColor pc_fragColor","#define gl_FragDepthEXT gl_FragDepth","#define texture2D texture","#define textureCube texture","#define texture2DProj textureProj","#define texture2DLodEXT textureLod","#define texture2DProjLodEXT textureProjLod","#define textureCubeLodEXT textureLod","#define texture2DGradEXT textureGrad","#define texture2DProjGradEXT textureProjGrad","#define textureCubeGradEXT textureGrad"].join(`
`)+`
`+p);let w=b+m+o,S=b+p+a,D=dE(r,r.VERTEX_SHADER,w),E=dE(r,r.FRAGMENT_SHADER,S);r.attachShader(x,D),r.attachShader(x,E),t.index0AttributeName!==void 0?r.bindAttribLocation(x,0,t.index0AttributeName):t.morphTargets===!0&&r.bindAttribLocation(x,0,"position"),r.linkProgram(x);function A(T){if(n.debug.checkShaderErrors){let F=r.getProgramInfoLog(x)||"",G=r.getShaderInfoLog(D)||"",W=r.getShaderInfoLog(E)||"",N=F.trim(),H=G.trim(),U=W.trim(),ee=!0,te=!0;if(r.getProgramParameter(x,r.LINK_STATUS)===!1)if(ee=!1,typeof n.debug.onShaderError=="function")n.debug.onShaderError(r,x,D,E);else{let he=hE(r,D,"vertex"),Se=hE(r,E,"fragment");Le("THREE.WebGLProgram: Shader Error "+r.getError()+" - VALIDATE_STATUS "+r.getProgramParameter(x,r.VALIDATE_STATUS)+`

Material Name: `+T.name+`
Material Type: `+T.type+`

Program Info Log: `+N+`
`+he+`
`+Se)}else N!==""?Oe("WebGLProgram: Program Info Log:",N):(H===""||U==="")&&(te=!1);te&&(T.diagnostics={runnable:ee,programLog:N,vertexShader:{log:H,prefix:m},fragmentShader:{log:U,prefix:p}})}r.deleteShader(D),r.deleteShader(E),y=new ya(r,x),C=JL(r,x)}let y;this.getUniforms=function(){return y===void 0&&A(this),y};let C;this.getAttributes=function(){return C===void 0&&A(this),C};let P=t.rendererExtensionParallelShaderCompile===!1;return this.isReady=function(){return P===!1&&(P=r.getProgramParameter(x,HL)),P},this.destroy=function(){i.releaseStatesOfProgram(this),r.deleteProgram(x),this.program=void 0},this.type=t.shaderType,this.name=t.shaderName,this.id=zL++,this.cacheKey=e,this.usedTimes=1,this.program=x,this.vertexShader=D,this.fragmentShader=E,this}var h2=0,Ey=class{constructor(){this.shaderCache=new Map,this.materialCache=new Map}update(e){let t=e.vertexShader,i=e.fragmentShader,r=this._getShaderStage(t),s=this._getShaderStage(i),o=this._getShaderCacheForMaterial(e);return o.has(r)===!1&&(o.add(r),r.usedTimes++),o.has(s)===!1&&(o.add(s),s.usedTimes++),this}remove(e){let t=this.materialCache.get(e);for(let i of t)i.usedTimes--,i.usedTimes===0&&this.shaderCache.delete(i.code);return this.materialCache.delete(e),this}getVertexShaderID(e){return this._getShaderStage(e.vertexShader).id}getFragmentShaderID(e){return this._getShaderStage(e.fragmentShader).id}dispose(){this.shaderCache.clear(),this.materialCache.clear()}_getShaderCacheForMaterial(e){let t=this.materialCache,i=t.get(e);return i===void 0&&(i=new Set,t.set(e,i)),i}_getShaderStage(e){let t=this.shaderCache,i=t.get(e);return i===void 0&&(i=new wy(e),t.set(e,i)),i}},wy=class{constructor(e){this.id=h2++,this.code=e,this.usedTimes=0}};function p2(n){return n===rs||n===tl||n===nl}function m2(n,e,t,i,r,s){let o=new Oc,a=new Ey,c=new Set,l=[],u=new Map,f=i.logarithmicDepthBuffer,d=i.precision,h={MeshDepthMaterial:"depth",MeshDistanceMaterial:"distance",MeshNormalMaterial:"normal",MeshBasicMaterial:"basic",MeshLambertMaterial:"lambert",MeshPhongMaterial:"phong",MeshToonMaterial:"toon",MeshStandardMaterial:"physical",MeshPhysicalMaterial:"physical",MeshMatcapMaterial:"matcap",LineBasicMaterial:"basic",LineDashedMaterial:"dashed",PointsMaterial:"points",ShadowMaterial:"shadow",SpriteMaterial:"sprite"};function g(y){return c.add(y),y===0?"uv":`uv${y}`}function x(y,C,P,T,F,G){let W=T.fog,N=F.geometry,H=y.isMeshStandardMaterial||y.isMeshLambertMaterial||y.isMeshPhongMaterial?T.environment:null,U=y.isMeshStandardMaterial||y.isMeshLambertMaterial&&!y.envMap||y.isMeshPhongMaterial&&!y.envMap,ee=e.get(y.envMap||H,U),te=ee&&ee.mapping===Yc?ee.image.height:null,he=h[y.type];y.precision!==null&&(d=i.getMaxPrecision(y.precision),d!==y.precision&&Oe("WebGLProgram.getParameters:",y.precision,"not supported, using",d,"instead."));let Se=N.morphAttributes.position||N.morphAttributes.normal||N.morphAttributes.color,De=Se!==void 0?Se.length:0,pt=0;N.morphAttributes.position!==void 0&&(pt=1),N.morphAttributes.normal!==void 0&&(pt=2),N.morphAttributes.color!==void 0&&(pt=3);let Mt,$e,J,ve;if(he){let je=qi[he];Mt=je.vertexShader,$e=je.fragmentShader}else Mt=y.vertexShader,$e=y.fragmentShader,a.update(y),J=a.getVertexShaderID(y),ve=a.getFragmentShaderID(y);let se=n.getRenderTarget(),Fe=n.state.buffers.depth.getReversed(),Ve=F.isInstancedMesh===!0,ke=F.isBatchedMesh===!0,Ot=!!y.map,it=!!y.matcap,bt=!!ee,Pt=!!y.aoMap,et=!!y.lightMap,Jt=!!y.bumpMap,Ft=!!y.normalMap,Un=!!y.displacementMap,R=!!y.emissiveMap,Kt=!!y.metalnessMap,rt=!!y.roughnessMap,It=y.anisotropy>0,ue=y.clearcoat>0,Ut=y.dispersion>0,M=y.iridescence>0,v=y.sheen>0,L=y.transmission>0,X=It&&!!y.anisotropyMap,Q=ue&&!!y.clearcoatMap,ne=ue&&!!y.clearcoatNormalMap,ce=ue&&!!y.clearcoatRoughnessMap,j=M&&!!y.iridescenceMap,Z=M&&!!y.iridescenceThicknessMap,ye=v&&!!y.sheenColorMap,Me=v&&!!y.sheenRoughnessMap,oe=!!y.specularMap,ie=!!y.specularColorMap,Ue=!!y.specularIntensityMap,qe=L&&!!y.transmissionMap,vt=L&&!!y.thicknessMap,I=!!y.gradientMap,re=!!y.alphaMap,$=y.alphaTest>0,_e=!!y.alphaHash,ae=!!y.extensions,K=Si;y.toneMapped&&(se===null||se.isXRRenderTarget===!0)&&(K=n.toneMapping);let we={shaderID:he,shaderType:y.type,shaderName:y.name,vertexShader:Mt,fragmentShader:$e,defines:y.defines,customVertexShaderID:J,customFragmentShaderID:ve,isRawShaderMaterial:y.isRawShaderMaterial===!0,glslVersion:y.glslVersion,precision:d,batching:ke,batchingColor:ke&&F._colorsTexture!==null,instancing:Ve,instancingColor:Ve&&F.instanceColor!==null,instancingMorph:Ve&&F.morphTexture!==null,outputColorSpace:se===null?n.outputColorSpace:se.isXRRenderTarget===!0?se.texture.colorSpace:at.workingColorSpace,alphaToCoverage:!!y.alphaToCoverage,map:Ot,matcap:it,envMap:bt,envMapMode:bt&&ee.mapping,envMapCubeUVHeight:te,aoMap:Pt,lightMap:et,bumpMap:Jt,normalMap:Ft,displacementMap:Un,emissiveMap:R,normalMapObjectSpace:Ft&&y.normalMapType===HS,normalMapTangentSpace:Ft&&y.normalMapType===ah,packedNormalMap:Ft&&y.normalMapType===ah&&p2(y.normalMap.format),metalnessMap:Kt,roughnessMap:rt,anisotropy:It,anisotropyMap:X,clearcoat:ue,clearcoatMap:Q,clearcoatNormalMap:ne,clearcoatRoughnessMap:ce,dispersion:Ut,iridescence:M,iridescenceMap:j,iridescenceThicknessMap:Z,sheen:v,sheenColorMap:ye,sheenRoughnessMap:Me,specularMap:oe,specularColorMap:ie,specularIntensityMap:Ue,transmission:L,transmissionMap:qe,thicknessMap:vt,gradientMap:I,opaque:y.transparent===!1&&y.blending===ks&&y.alphaToCoverage===!1,alphaMap:re,alphaTest:$,alphaHash:_e,combine:y.combine,mapUv:Ot&&g(y.map.channel),aoMapUv:Pt&&g(y.aoMap.channel),lightMapUv:et&&g(y.lightMap.channel),bumpMapUv:Jt&&g(y.bumpMap.channel),normalMapUv:Ft&&g(y.normalMap.channel),displacementMapUv:Un&&g(y.displacementMap.channel),emissiveMapUv:R&&g(y.emissiveMap.channel),metalnessMapUv:Kt&&g(y.metalnessMap.channel),roughnessMapUv:rt&&g(y.roughnessMap.channel),anisotropyMapUv:X&&g(y.anisotropyMap.channel),clearcoatMapUv:Q&&g(y.clearcoatMap.channel),clearcoatNormalMapUv:ne&&g(y.clearcoatNormalMap.channel),clearcoatRoughnessMapUv:ce&&g(y.clearcoatRoughnessMap.channel),iridescenceMapUv:j&&g(y.iridescenceMap.channel),iridescenceThicknessMapUv:Z&&g(y.iridescenceThicknessMap.channel),sheenColorMapUv:ye&&g(y.sheenColorMap.channel),sheenRoughnessMapUv:Me&&g(y.sheenRoughnessMap.channel),specularMapUv:oe&&g(y.specularMap.channel),specularColorMapUv:ie&&g(y.specularColorMap.channel),specularIntensityMapUv:Ue&&g(y.specularIntensityMap.channel),transmissionMapUv:qe&&g(y.transmissionMap.channel),thicknessMapUv:vt&&g(y.thicknessMap.channel),alphaMapUv:re&&g(y.alphaMap.channel),vertexTangents:!!N.attributes.tangent&&(Ft||It),vertexNormals:!!N.attributes.normal,vertexColors:y.vertexColors,vertexAlphas:y.vertexColors===!0&&!!N.attributes.color&&N.attributes.color.itemSize===4,pointsUvs:F.isPoints===!0&&!!N.attributes.uv&&(Ot||re),fog:!!W,useFog:y.fog===!0,fogExp2:!!W&&W.isFogExp2,flatShading:y.wireframe===!1&&(y.flatShading===!0||N.attributes.normal===void 0&&Ft===!1&&(y.isMeshLambertMaterial||y.isMeshPhongMaterial||y.isMeshStandardMaterial||y.isMeshPhysicalMaterial)),sizeAttenuation:y.sizeAttenuation===!0,logarithmicDepthBuffer:f,reversedDepthBuffer:Fe,skinning:F.isSkinnedMesh===!0,morphTargets:N.morphAttributes.position!==void 0,morphNormals:N.morphAttributes.normal!==void 0,morphColors:N.morphAttributes.color!==void 0,morphTargetsCount:De,morphTextureStride:pt,numDirLights:C.directional.length,numPointLights:C.point.length,numSpotLights:C.spot.length,numSpotLightMaps:C.spotLightMap.length,numRectAreaLights:C.rectArea.length,numHemiLights:C.hemi.length,numDirLightShadows:C.directionalShadowMap.length,numPointLightShadows:C.pointShadowMap.length,numSpotLightShadows:C.spotShadowMap.length,numSpotLightShadowsWithMaps:C.numSpotLightShadowsWithMaps,numLightProbes:C.numLightProbes,numLightProbeGrids:G.length,numClippingPlanes:s.numPlanes,numClipIntersection:s.numIntersection,dithering:y.dithering,shadowMapEnabled:n.shadowMap.enabled&&P.length>0,shadowMapType:n.shadowMap.type,toneMapping:K,decodeVideoTexture:Ot&&y.map.isVideoTexture===!0&&at.getTransfer(y.map.colorSpace)===xt,decodeVideoTextureEmissive:R&&y.emissiveMap.isVideoTexture===!0&&at.getTransfer(y.emissiveMap.colorSpace)===xt,premultipliedAlpha:y.premultipliedAlpha,doubleSided:y.side===Gi,flipSided:y.side===mn,useDepthPacking:y.depthPacking>=0,depthPacking:y.depthPacking||0,index0AttributeName:y.index0AttributeName,extensionClipCullDistance:ae&&y.extensions.clipCullDistance===!0&&t.has("WEBGL_clip_cull_distance"),extensionMultiDraw:(ae&&y.extensions.multiDraw===!0||ke)&&t.has("WEBGL_multi_draw"),rendererExtensionParallelShaderCompile:t.has("KHR_parallel_shader_compile"),customProgramCacheKey:y.customProgramCacheKey()};return we.vertexUv1s=c.has(1),we.vertexUv2s=c.has(2),we.vertexUv3s=c.has(3),c.clear(),we}function m(y){let C=[];if(y.shaderID?C.push(y.shaderID):(C.push(y.customVertexShaderID),C.push(y.customFragmentShaderID)),y.defines!==void 0)for(let P in y.defines)C.push(P),C.push(y.defines[P]);return y.isRawShaderMaterial===!1&&(p(C,y),b(C,y),C.push(n.outputColorSpace)),C.push(y.customProgramCacheKey),C.join()}function p(y,C){y.push(C.precision),y.push(C.outputColorSpace),y.push(C.envMapMode),y.push(C.envMapCubeUVHeight),y.push(C.mapUv),y.push(C.alphaMapUv),y.push(C.lightMapUv),y.push(C.aoMapUv),y.push(C.bumpMapUv),y.push(C.normalMapUv),y.push(C.displacementMapUv),y.push(C.emissiveMapUv),y.push(C.metalnessMapUv),y.push(C.roughnessMapUv),y.push(C.anisotropyMapUv),y.push(C.clearcoatMapUv),y.push(C.clearcoatNormalMapUv),y.push(C.clearcoatRoughnessMapUv),y.push(C.iridescenceMapUv),y.push(C.iridescenceThicknessMapUv),y.push(C.sheenColorMapUv),y.push(C.sheenRoughnessMapUv),y.push(C.specularMapUv),y.push(C.specularColorMapUv),y.push(C.specularIntensityMapUv),y.push(C.transmissionMapUv),y.push(C.thicknessMapUv),y.push(C.combine),y.push(C.fogExp2),y.push(C.sizeAttenuation),y.push(C.morphTargetsCount),y.push(C.morphAttributeCount),y.push(C.numDirLights),y.push(C.numPointLights),y.push(C.numSpotLights),y.push(C.numSpotLightMaps),y.push(C.numHemiLights),y.push(C.numRectAreaLights),y.push(C.numDirLightShadows),y.push(C.numPointLightShadows),y.push(C.numSpotLightShadows),y.push(C.numSpotLightShadowsWithMaps),y.push(C.numLightProbes),y.push(C.shadowMapType),y.push(C.toneMapping),y.push(C.numClippingPlanes),y.push(C.numClipIntersection),y.push(C.depthPacking)}function b(y,C){o.disableAll(),C.instancing&&o.enable(0),C.instancingColor&&o.enable(1),C.instancingMorph&&o.enable(2),C.matcap&&o.enable(3),C.envMap&&o.enable(4),C.normalMapObjectSpace&&o.enable(5),C.normalMapTangentSpace&&o.enable(6),C.clearcoat&&o.enable(7),C.iridescence&&o.enable(8),C.alphaTest&&o.enable(9),C.vertexColors&&o.enable(10),C.vertexAlphas&&o.enable(11),C.vertexUv1s&&o.enable(12),C.vertexUv2s&&o.enable(13),C.vertexUv3s&&o.enable(14),C.vertexTangents&&o.enable(15),C.anisotropy&&o.enable(16),C.alphaHash&&o.enable(17),C.batching&&o.enable(18),C.dispersion&&o.enable(19),C.batchingColor&&o.enable(20),C.gradientMap&&o.enable(21),C.packedNormalMap&&o.enable(22),C.vertexNormals&&o.enable(23),y.push(o.mask),o.disableAll(),C.fog&&o.enable(0),C.useFog&&o.enable(1),C.flatShading&&o.enable(2),C.logarithmicDepthBuffer&&o.enable(3),C.reversedDepthBuffer&&o.enable(4),C.skinning&&o.enable(5),C.morphTargets&&o.enable(6),C.morphNormals&&o.enable(7),C.morphColors&&o.enable(8),C.premultipliedAlpha&&o.enable(9),C.shadowMapEnabled&&o.enable(10),C.doubleSided&&o.enable(11),C.flipSided&&o.enable(12),C.useDepthPacking&&o.enable(13),C.dithering&&o.enable(14),C.transmission&&o.enable(15),C.sheen&&o.enable(16),C.opaque&&o.enable(17),C.pointsUvs&&o.enable(18),C.decodeVideoTexture&&o.enable(19),C.decodeVideoTextureEmissive&&o.enable(20),C.alphaToCoverage&&o.enable(21),C.numLightProbeGrids>0&&o.enable(22),y.push(o.mask)}function w(y){let C=h[y.type],P;if(C){let T=qi[C];P=QS.clone(T.uniforms)}else P=y.uniforms;return P}function S(y,C){let P=u.get(C);return P!==void 0?++P.usedTimes:(P=new f2(n,C,y,r),l.push(P),u.set(C,P)),P}function D(y){if(--y.usedTimes===0){let C=l.indexOf(y);l[C]=l[l.length-1],l.pop(),u.delete(y.cacheKey),y.destroy()}}function E(y){a.remove(y)}function A(){a.dispose()}return{getParameters:x,getProgramCacheKey:m,getUniforms:w,acquireProgram:S,releaseProgram:D,releaseShaderCache:E,programs:l,dispose:A}}function g2(){let n=new WeakMap;function e(o){return n.has(o)}function t(o){let a=n.get(o);return a===void 0&&(a={},n.set(o,a)),a}function i(o){n.delete(o)}function r(o,a,c){n.get(o)[a]=c}function s(){n=new WeakMap}return{has:e,get:t,remove:i,update:r,dispose:s}}function v2(n,e){return n.groupOrder!==e.groupOrder?n.groupOrder-e.groupOrder:n.renderOrder!==e.renderOrder?n.renderOrder-e.renderOrder:n.material.id!==e.material.id?n.material.id-e.material.id:n.materialVariant!==e.materialVariant?n.materialVariant-e.materialVariant:n.z!==e.z?n.z-e.z:n.id-e.id}function yE(n,e){return n.groupOrder!==e.groupOrder?n.groupOrder-e.groupOrder:n.renderOrder!==e.renderOrder?n.renderOrder-e.renderOrder:n.z!==e.z?e.z-n.z:n.id-e.id}function _E(){let n=[],e=0,t=[],i=[],r=[];function s(){e=0,t.length=0,i.length=0,r.length=0}function o(d){let h=0;return d.isInstancedMesh&&(h+=2),d.isSkinnedMesh&&(h+=1),h}function a(d,h,g,x,m,p){let b=n[e];return b===void 0?(b={id:d.id,object:d,geometry:h,material:g,materialVariant:o(d),groupOrder:x,renderOrder:d.renderOrder,z:m,group:p},n[e]=b):(b.id=d.id,b.object=d,b.geometry=h,b.material=g,b.materialVariant=o(d),b.groupOrder=x,b.renderOrder=d.renderOrder,b.z=m,b.group=p),e++,b}function c(d,h,g,x,m,p){let b=a(d,h,g,x,m,p);g.transmission>0?i.push(b):g.transparent===!0?r.push(b):t.push(b)}function l(d,h,g,x,m,p){let b=a(d,h,g,x,m,p);g.transmission>0?i.unshift(b):g.transparent===!0?r.unshift(b):t.unshift(b)}function u(d,h){t.length>1&&t.sort(d||v2),i.length>1&&i.sort(h||yE),r.length>1&&r.sort(h||yE)}function f(){for(let d=e,h=n.length;d<h;d++){let g=n[d];if(g.id===null)break;g.id=null,g.object=null,g.geometry=null,g.material=null,g.group=null}}return{opaque:t,transmissive:i,transparent:r,init:s,push:c,unshift:l,finish:f,sort:u}}function y2(){let n=new WeakMap;function e(i,r){let s=n.get(i),o;return s===void 0?(o=new _E,n.set(i,[o])):r>=s.length?(o=new _E,s.push(o)):o=s[r],o}function t(){n=new WeakMap}return{get:e,dispose:t}}function _2(){let n={};return{get:function(e){if(n[e.id]!==void 0)return n[e.id];let t;switch(e.type){case"DirectionalLight":t={direction:new k,color:new ct};break;case"SpotLight":t={position:new k,direction:new k,color:new ct,distance:0,coneCos:0,penumbraCos:0,decay:0};break;case"PointLight":t={position:new k,color:new ct,distance:0,decay:0};break;case"HemisphereLight":t={direction:new k,skyColor:new ct,groundColor:new ct};break;case"RectAreaLight":t={color:new ct,position:new k,halfWidth:new k,halfHeight:new k};break}return n[e.id]=t,t}}}function x2(){let n={};return{get:function(e){if(n[e.id]!==void 0)return n[e.id];let t;switch(e.type){case"DirectionalLight":t={shadowIntensity:1,shadowBias:0,shadowNormalBias:0,shadowRadius:1,shadowMapSize:new gt};break;case"SpotLight":t={shadowIntensity:1,shadowBias:0,shadowNormalBias:0,shadowRadius:1,shadowMapSize:new gt};break;case"PointLight":t={shadowIntensity:1,shadowBias:0,shadowNormalBias:0,shadowRadius:1,shadowMapSize:new gt,shadowCameraNear:1,shadowCameraFar:1e3};break}return n[e.id]=t,t}}}var M2=0;function b2(n,e){return(e.castShadow?2:0)-(n.castShadow?2:0)+(e.map?1:0)-(n.map?1:0)}function S2(n){let e=new _2,t=x2(),i={version:0,hash:{directionalLength:-1,pointLength:-1,spotLength:-1,rectAreaLength:-1,hemiLength:-1,numDirectionalShadows:-1,numPointShadows:-1,numSpotShadows:-1,numSpotMaps:-1,numLightProbes:-1},ambient:[0,0,0],probe:[],directional:[],directionalShadow:[],directionalShadowMap:[],directionalShadowMatrix:[],spot:[],spotLightMap:[],spotShadow:[],spotShadowMap:[],spotLightMatrix:[],rectArea:[],rectAreaLTC1:null,rectAreaLTC2:null,point:[],pointShadow:[],pointShadowMap:[],pointShadowMatrix:[],hemi:[],numSpotLightShadowsWithMaps:0,numLightProbes:0};for(let l=0;l<9;l++)i.probe.push(new k);let r=new k,s=new Lt,o=new Lt;function a(l){let u=0,f=0,d=0;for(let C=0;C<9;C++)i.probe[C].set(0,0,0);let h=0,g=0,x=0,m=0,p=0,b=0,w=0,S=0,D=0,E=0,A=0;l.sort(b2);for(let C=0,P=l.length;C<P;C++){let T=l[C],F=T.color,G=T.intensity,W=T.distance,N=null;if(T.shadow&&T.shadow.map&&(T.shadow.map.texture.format===rs?N=T.shadow.map.texture:N=T.shadow.map.depthTexture||T.shadow.map.texture),T.isAmbientLight)u+=F.r*G,f+=F.g*G,d+=F.b*G;else if(T.isLightProbe){for(let H=0;H<9;H++)i.probe[H].addScaledVector(T.sh.coefficients[H],G);A++}else if(T.isDirectionalLight){let H=e.get(T);if(H.color.copy(T.color).multiplyScalar(T.intensity),T.castShadow){let U=T.shadow,ee=t.get(T);ee.shadowIntensity=U.intensity,ee.shadowBias=U.bias,ee.shadowNormalBias=U.normalBias,ee.shadowRadius=U.radius,ee.shadowMapSize=U.mapSize,i.directionalShadow[h]=ee,i.directionalShadowMap[h]=N,i.directionalShadowMatrix[h]=T.shadow.matrix,b++}i.directional[h]=H,h++}else if(T.isSpotLight){let H=e.get(T);H.position.setFromMatrixPosition(T.matrixWorld),H.color.copy(F).multiplyScalar(G),H.distance=W,H.coneCos=Math.cos(T.angle),H.penumbraCos=Math.cos(T.angle*(1-T.penumbra)),H.decay=T.decay,i.spot[x]=H;let U=T.shadow;if(T.map&&(i.spotLightMap[D]=T.map,D++,U.updateMatrices(T),T.castShadow&&E++),i.spotLightMatrix[x]=U.matrix,T.castShadow){let ee=t.get(T);ee.shadowIntensity=U.intensity,ee.shadowBias=U.bias,ee.shadowNormalBias=U.normalBias,ee.shadowRadius=U.radius,ee.shadowMapSize=U.mapSize,i.spotShadow[x]=ee,i.spotShadowMap[x]=N,S++}x++}else if(T.isRectAreaLight){let H=e.get(T);H.color.copy(F).multiplyScalar(G),H.halfWidth.set(T.width*.5,0,0),H.halfHeight.set(0,T.height*.5,0),i.rectArea[m]=H,m++}else if(T.isPointLight){let H=e.get(T);if(H.color.copy(T.color).multiplyScalar(T.intensity),H.distance=T.distance,H.decay=T.decay,T.castShadow){let U=T.shadow,ee=t.get(T);ee.shadowIntensity=U.intensity,ee.shadowBias=U.bias,ee.shadowNormalBias=U.normalBias,ee.shadowRadius=U.radius,ee.shadowMapSize=U.mapSize,ee.shadowCameraNear=U.camera.near,ee.shadowCameraFar=U.camera.far,i.pointShadow[g]=ee,i.pointShadowMap[g]=N,i.pointShadowMatrix[g]=T.shadow.matrix,w++}i.point[g]=H,g++}else if(T.isHemisphereLight){let H=e.get(T);H.skyColor.copy(T.color).multiplyScalar(G),H.groundColor.copy(T.groundColor).multiplyScalar(G),i.hemi[p]=H,p++}}m>0&&(n.has("OES_texture_float_linear")===!0?(i.rectAreaLTC1=fe.LTC_FLOAT_1,i.rectAreaLTC2=fe.LTC_FLOAT_2):(i.rectAreaLTC1=fe.LTC_HALF_1,i.rectAreaLTC2=fe.LTC_HALF_2)),i.ambient[0]=u,i.ambient[1]=f,i.ambient[2]=d;let y=i.hash;(y.directionalLength!==h||y.pointLength!==g||y.spotLength!==x||y.rectAreaLength!==m||y.hemiLength!==p||y.numDirectionalShadows!==b||y.numPointShadows!==w||y.numSpotShadows!==S||y.numSpotMaps!==D||y.numLightProbes!==A)&&(i.directional.length=h,i.spot.length=x,i.rectArea.length=m,i.point.length=g,i.hemi.length=p,i.directionalShadow.length=b,i.directionalShadowMap.length=b,i.pointShadow.length=w,i.pointShadowMap.length=w,i.spotShadow.length=S,i.spotShadowMap.length=S,i.directionalShadowMatrix.length=b,i.pointShadowMatrix.length=w,i.spotLightMatrix.length=S+D-E,i.spotLightMap.length=D,i.numSpotLightShadowsWithMaps=E,i.numLightProbes=A,y.directionalLength=h,y.pointLength=g,y.spotLength=x,y.rectAreaLength=m,y.hemiLength=p,y.numDirectionalShadows=b,y.numPointShadows=w,y.numSpotShadows=S,y.numSpotMaps=D,y.numLightProbes=A,i.version=M2++)}function c(l,u){let f=0,d=0,h=0,g=0,x=0,m=u.matrixWorldInverse;for(let p=0,b=l.length;p<b;p++){let w=l[p];if(w.isDirectionalLight){let S=i.directional[f];S.direction.setFromMatrixPosition(w.matrixWorld),r.setFromMatrixPosition(w.target.matrixWorld),S.direction.sub(r),S.direction.transformDirection(m),f++}else if(w.isSpotLight){let S=i.spot[h];S.position.setFromMatrixPosition(w.matrixWorld),S.position.applyMatrix4(m),S.direction.setFromMatrixPosition(w.matrixWorld),r.setFromMatrixPosition(w.target.matrixWorld),S.direction.sub(r),S.direction.transformDirection(m),h++}else if(w.isRectAreaLight){let S=i.rectArea[g];S.position.setFromMatrixPosition(w.matrixWorld),S.position.applyMatrix4(m),o.identity(),s.copy(w.matrixWorld),s.premultiply(m),o.extractRotation(s),S.halfWidth.set(w.width*.5,0,0),S.halfHeight.set(0,w.height*.5,0),S.halfWidth.applyMatrix4(o),S.halfHeight.applyMatrix4(o),g++}else if(w.isPointLight){let S=i.point[d];S.position.setFromMatrixPosition(w.matrixWorld),S.position.applyMatrix4(m),d++}else if(w.isHemisphereLight){let S=i.hemi[x];S.direction.setFromMatrixPosition(w.matrixWorld),S.direction.transformDirection(m),x++}}}return{setup:a,setupView:c,state:i}}function xE(n){let e=new S2(n),t=[],i=[],r=[];function s(d){f.camera=d,t.length=0,i.length=0,r.length=0}function o(d){t.push(d)}function a(d){i.push(d)}function c(d){r.push(d)}function l(){e.setup(t)}function u(d){e.setupView(t,d)}let f={lightsArray:t,shadowsArray:i,lightProbeGridArray:r,camera:null,lights:e,transmissionRenderTarget:{},textureUnits:0};return{init:s,state:f,setupLights:l,setupLightsView:u,pushLight:o,pushShadow:a,pushLightProbeGrid:c}}function E2(n){let e=new WeakMap;function t(r,s=0){let o=e.get(r),a;return o===void 0?(a=new xE(n),e.set(r,[a])):s>=o.length?(a=new xE(n),o.push(a)):a=o[s],a}function i(){e=new WeakMap}return{get:t,dispose:i}}var w2=`void main() {
	gl_Position = vec4( position, 1.0 );
}`,C2=`uniform sampler2D shadow_pass;
uniform vec2 resolution;
uniform float radius;
void main() {
	const float samples = float( VSM_SAMPLES );
	float mean = 0.0;
	float squared_mean = 0.0;
	float uvStride = samples <= 1.0 ? 0.0 : 2.0 / ( samples - 1.0 );
	float uvStart = samples <= 1.0 ? 0.0 : - 1.0;
	for ( float i = 0.0; i < samples; i ++ ) {
		float uvOffset = uvStart + i * uvStride;
		#ifdef HORIZONTAL_PASS
			vec2 distribution = texture2D( shadow_pass, ( gl_FragCoord.xy + vec2( uvOffset, 0.0 ) * radius ) / resolution ).rg;
			mean += distribution.x;
			squared_mean += distribution.y * distribution.y + distribution.x * distribution.x;
		#else
			float depth = texture2D( shadow_pass, ( gl_FragCoord.xy + vec2( 0.0, uvOffset ) * radius ) / resolution ).r;
			mean += depth;
			squared_mean += depth * depth;
		#endif
	}
	mean = mean / samples;
	squared_mean = squared_mean / samples;
	float std_dev = sqrt( max( 0.0, squared_mean - mean * mean ) );
	gl_FragColor = vec4( mean, std_dev, 0.0, 1.0 );
}`,T2=[new k(1,0,0),new k(-1,0,0),new k(0,1,0),new k(0,-1,0),new k(0,0,1),new k(0,0,-1)],D2=[new k(0,-1,0),new k(0,-1,0),new k(0,0,1),new k(0,0,-1),new k(0,-1,0),new k(0,-1,0)],ME=new Lt,sl=new k,yy=new k;function A2(n,e,t){let i=new aa,r=new gt,s=new gt,o=new kt,a=new cf,c=new lf,l={},u=t.maxTextureSize,f={[xr]:mn,[mn]:xr,[Gi]:Gi},d=new Xn({defines:{VSM_SAMPLES:8},uniforms:{shadow_pass:{value:null},resolution:{value:new gt},radius:{value:4}},vertexShader:w2,fragmentShader:C2}),h=d.clone();h.defines.HORIZONTAL_PASS=1;let g=new Tn;g.setAttribute("position",new Cn(new Float32Array([-1,-1,.5,3,-1,.5,-1,3,.5]),3));let x=new tn(g,d),m=this;this.enabled=!1,this.autoUpdate=!0,this.needsUpdate=!1,this.type=qc;let p=this.type;this.render=function(E,A,y){if(m.enabled===!1||m.autoUpdate===!1&&m.needsUpdate===!1||E.length===0)return;this.type===yS&&(Oe("WebGLShadowMap: PCFSoftShadowMap has been deprecated. Using PCFShadowMap instead."),this.type=qc);let C=n.getRenderTarget(),P=n.getActiveCubeFace(),T=n.getActiveMipmapLevel(),F=n.state;F.setBlending(ji),F.buffers.depth.getReversed()===!0?F.buffers.color.setClear(0,0,0,0):F.buffers.color.setClear(1,1,1,1),F.buffers.depth.setTest(!0),F.setScissorTest(!1);let G=p!==this.type;G&&A.traverse(function(W){W.material&&(Array.isArray(W.material)?W.material.forEach(N=>N.needsUpdate=!0):W.material.needsUpdate=!0)});for(let W=0,N=E.length;W<N;W++){let H=E[W],U=H.shadow;if(U===void 0){Oe("WebGLShadowMap:",H,"has no shadow.");continue}if(U.autoUpdate===!1&&U.needsUpdate===!1)continue;r.copy(U.mapSize);let ee=U.getFrameExtents();r.multiply(ee),s.copy(U.mapSize),(r.x>u||r.y>u)&&(r.x>u&&(s.x=Math.floor(u/ee.x),r.x=s.x*ee.x,U.mapSize.x=s.x),r.y>u&&(s.y=Math.floor(u/ee.y),r.y=s.y*ee.y,U.mapSize.y=s.y));let te=n.state.buffers.depth.getReversed();if(U.camera._reversedDepth=te,U.map===null||G===!0){if(U.map!==null&&(U.map.depthTexture!==null&&(U.map.depthTexture.dispose(),U.map.depthTexture=null),U.map.dispose()),this.type===pa){if(H.isPointLight){Oe("WebGLShadowMap: VSM shadow maps are not supported for PointLights. Use PCF or BasicShadowMap instead.");continue}U.map=new qn(r.x,r.y,{format:rs,type:Wi,minFilter:pn,magFilter:pn,generateMipmaps:!1}),U.map.texture.name=H.name+".shadowMap",U.map.depthTexture=new br(r.x,r.y,wi),U.map.depthTexture.name=H.name+".shadowMapDepth",U.map.depthTexture.format=Vi,U.map.depthTexture.compareFunction=null,U.map.depthTexture.minFilter=ln,U.map.depthTexture.magFilter=ln}else H.isPointLight?(U.map=new hh(r.x),U.map.depthTexture=new of(r.x,Ei)):(U.map=new qn(r.x,r.y),U.map.depthTexture=new br(r.x,r.y,Ei)),U.map.depthTexture.name=H.name+".shadowMap",U.map.depthTexture.format=Vi,this.type===qc?(U.map.depthTexture.compareFunction=te?lh:ch,U.map.depthTexture.minFilter=pn,U.map.depthTexture.magFilter=pn):(U.map.depthTexture.compareFunction=null,U.map.depthTexture.minFilter=ln,U.map.depthTexture.magFilter=ln);U.camera.updateProjectionMatrix()}let he=U.map.isWebGLCubeRenderTarget?6:1;for(let Se=0;Se<he;Se++){if(U.map.isWebGLCubeRenderTarget)n.setRenderTarget(U.map,Se),n.clear();else{Se===0&&(n.setRenderTarget(U.map),n.clear());let De=U.getViewport(Se);o.set(s.x*De.x,s.y*De.y,s.x*De.z,s.y*De.w),F.viewport(o)}if(H.isPointLight){let De=U.camera,pt=U.matrix,Mt=H.distance||De.far;Mt!==De.far&&(De.far=Mt,De.updateProjectionMatrix()),sl.setFromMatrixPosition(H.matrixWorld),De.position.copy(sl),yy.copy(De.position),yy.add(T2[Se]),De.up.copy(D2[Se]),De.lookAt(yy),De.updateMatrixWorld(),pt.makeTranslation(-sl.x,-sl.y,-sl.z),ME.multiplyMatrices(De.projectionMatrix,De.matrixWorldInverse),U._frustum.setFromProjectionMatrix(ME,De.coordinateSystem,De.reversedDepth)}else U.updateMatrices(H);i=U.getFrustum(),S(A,y,U.camera,H,this.type)}U.isPointLightShadow!==!0&&this.type===pa&&b(U,y),U.needsUpdate=!1}p=this.type,m.needsUpdate=!1,n.setRenderTarget(C,P,T)};function b(E,A){let y=e.update(x);d.defines.VSM_SAMPLES!==E.blurSamples&&(d.defines.VSM_SAMPLES=E.blurSamples,h.defines.VSM_SAMPLES=E.blurSamples,d.needsUpdate=!0,h.needsUpdate=!0),E.mapPass===null&&(E.mapPass=new qn(r.x,r.y,{format:rs,type:Wi})),d.uniforms.shadow_pass.value=E.map.depthTexture,d.uniforms.resolution.value=E.mapSize,d.uniforms.radius.value=E.radius,n.setRenderTarget(E.mapPass),n.clear(),n.renderBufferDirect(A,null,y,d,x,null),h.uniforms.shadow_pass.value=E.mapPass.texture,h.uniforms.resolution.value=E.mapSize,h.uniforms.radius.value=E.radius,n.setRenderTarget(E.map),n.clear(),n.renderBufferDirect(A,null,y,h,x,null)}function w(E,A,y,C){let P=null,T=y.isPointLight===!0?E.customDistanceMaterial:E.customDepthMaterial;if(T!==void 0)P=T;else if(P=y.isPointLight===!0?c:a,n.localClippingEnabled&&A.clipShadows===!0&&Array.isArray(A.clippingPlanes)&&A.clippingPlanes.length!==0||A.displacementMap&&A.displacementScale!==0||A.alphaMap&&A.alphaTest>0||A.map&&A.alphaTest>0||A.alphaToCoverage===!0){let F=P.uuid,G=A.uuid,W=l[F];W===void 0&&(W={},l[F]=W);let N=W[G];N===void 0&&(N=P.clone(),W[G]=N,A.addEventListener("dispose",D)),P=N}if(P.visible=A.visible,P.wireframe=A.wireframe,C===pa?P.side=A.shadowSide!==null?A.shadowSide:A.side:P.side=A.shadowSide!==null?A.shadowSide:f[A.side],P.alphaMap=A.alphaMap,P.alphaTest=A.alphaToCoverage===!0?.5:A.alphaTest,P.map=A.map,P.clipShadows=A.clipShadows,P.clippingPlanes=A.clippingPlanes,P.clipIntersection=A.clipIntersection,P.displacementMap=A.displacementMap,P.displacementScale=A.displacementScale,P.displacementBias=A.displacementBias,P.wireframeLinewidth=A.wireframeLinewidth,P.linewidth=A.linewidth,y.isPointLight===!0&&P.isMeshDistanceMaterial===!0){let F=n.properties.get(P);F.light=y}return P}function S(E,A,y,C,P){if(E.visible===!1)return;if(E.layers.test(A.layers)&&(E.isMesh||E.isLine||E.isPoints)&&(E.castShadow||E.receiveShadow&&P===pa)&&(!E.frustumCulled||i.intersectsObject(E))){E.modelViewMatrix.multiplyMatrices(y.matrixWorldInverse,E.matrixWorld);let G=e.update(E),W=E.material;if(Array.isArray(W)){let N=G.groups;for(let H=0,U=N.length;H<U;H++){let ee=N[H],te=W[ee.materialIndex];if(te&&te.visible){let he=w(E,te,C,P);E.onBeforeShadow(n,E,A,y,G,he,ee),n.renderBufferDirect(y,null,G,he,E,ee),E.onAfterShadow(n,E,A,y,G,he,ee)}}}else if(W.visible){let N=w(E,W,C,P);E.onBeforeShadow(n,E,A,y,G,N,null),n.renderBufferDirect(y,null,G,N,E,null),E.onAfterShadow(n,E,A,y,G,N,null)}}let F=E.children;for(let G=0,W=F.length;G<W;G++)S(F[G],A,y,C,P)}function D(E){E.target.removeEventListener("dispose",D);for(let y in l){let C=l[y],P=E.target.uuid;P in C&&(C[P].dispose(),delete C[P])}}}function I2(n,e){function t(){let I=!1,re=new kt,$=null,_e=new kt(0,0,0,0);return{setMask:function(ae){$!==ae&&!I&&(n.colorMask(ae,ae,ae,ae),$=ae)},setLocked:function(ae){I=ae},setClear:function(ae,K,we,je,zt){zt===!0&&(ae*=je,K*=je,we*=je),re.set(ae,K,we,je),_e.equals(re)===!1&&(n.clearColor(ae,K,we,je),_e.copy(re))},reset:function(){I=!1,$=null,_e.set(-1,0,0,0)}}}function i(){let I=!1,re=!1,$=null,_e=null,ae=null;return{setReversed:function(K){if(re!==K){let we=e.get("EXT_clip_control");K?we.clipControlEXT(we.LOWER_LEFT_EXT,we.ZERO_TO_ONE_EXT):we.clipControlEXT(we.LOWER_LEFT_EXT,we.NEGATIVE_ONE_TO_ONE_EXT),re=K;let je=ae;ae=null,this.setClear(je)}},getReversed:function(){return re},setTest:function(K){K?se(n.DEPTH_TEST):Fe(n.DEPTH_TEST)},setMask:function(K){$!==K&&!I&&(n.depthMask(K),$=K)},setFunc:function(K){if(re&&(K=JS[K]),_e!==K){switch(K){case Gd:n.depthFunc(n.NEVER);break;case jd:n.depthFunc(n.ALWAYS);break;case Wd:n.depthFunc(n.LESS);break;case Us:n.depthFunc(n.LEQUAL);break;case $d:n.depthFunc(n.EQUAL);break;case qd:n.depthFunc(n.GEQUAL);break;case Xd:n.depthFunc(n.GREATER);break;case Yd:n.depthFunc(n.NOTEQUAL);break;default:n.depthFunc(n.LEQUAL)}_e=K}},setLocked:function(K){I=K},setClear:function(K){ae!==K&&(ae=K,re&&(K=1-K),n.clearDepth(K))},reset:function(){I=!1,$=null,_e=null,ae=null,re=!1}}}function r(){let I=!1,re=null,$=null,_e=null,ae=null,K=null,we=null,je=null,zt=null;return{setTest:function(St){I||(St?se(n.STENCIL_TEST):Fe(n.STENCIL_TEST))},setMask:function(St){re!==St&&!I&&(n.stencilMask(St),re=St)},setFunc:function(St,Xi,Ci){($!==St||_e!==Xi||ae!==Ci)&&(n.stencilFunc(St,Xi,Ci),$=St,_e=Xi,ae=Ci)},setOp:function(St,Xi,Ci){(K!==St||we!==Xi||je!==Ci)&&(n.stencilOp(St,Xi,Ci),K=St,we=Xi,je=Ci)},setLocked:function(St){I=St},setClear:function(St){zt!==St&&(n.clearStencil(St),zt=St)},reset:function(){I=!1,re=null,$=null,_e=null,ae=null,K=null,we=null,je=null,zt=null}}}let s=new t,o=new i,a=new r,c=new WeakMap,l=new WeakMap,u={},f={},d={},h=new WeakMap,g=[],x=null,m=!1,p=null,b=null,w=null,S=null,D=null,E=null,A=null,y=new ct(0,0,0),C=0,P=!1,T=null,F=null,G=null,W=null,N=null,H=n.getParameter(n.MAX_COMBINED_TEXTURE_IMAGE_UNITS),U=!1,ee=0,te=n.getParameter(n.VERSION);te.indexOf("WebGL")!==-1?(ee=parseFloat(/^WebGL (\d)/.exec(te)[1]),U=ee>=1):te.indexOf("OpenGL ES")!==-1&&(ee=parseFloat(/^OpenGL ES (\d)/.exec(te)[1]),U=ee>=2);let he=null,Se={},De=n.getParameter(n.SCISSOR_BOX),pt=n.getParameter(n.VIEWPORT),Mt=new kt().fromArray(De),$e=new kt().fromArray(pt);function J(I,re,$,_e){let ae=new Uint8Array(4),K=n.createTexture();n.bindTexture(I,K),n.texParameteri(I,n.TEXTURE_MIN_FILTER,n.NEAREST),n.texParameteri(I,n.TEXTURE_MAG_FILTER,n.NEAREST);for(let we=0;we<$;we++)I===n.TEXTURE_3D||I===n.TEXTURE_2D_ARRAY?n.texImage3D(re,0,n.RGBA,1,1,_e,0,n.RGBA,n.UNSIGNED_BYTE,ae):n.texImage2D(re+we,0,n.RGBA,1,1,0,n.RGBA,n.UNSIGNED_BYTE,ae);return K}let ve={};ve[n.TEXTURE_2D]=J(n.TEXTURE_2D,n.TEXTURE_2D,1),ve[n.TEXTURE_CUBE_MAP]=J(n.TEXTURE_CUBE_MAP,n.TEXTURE_CUBE_MAP_POSITIVE_X,6),ve[n.TEXTURE_2D_ARRAY]=J(n.TEXTURE_2D_ARRAY,n.TEXTURE_2D_ARRAY,1,1),ve[n.TEXTURE_3D]=J(n.TEXTURE_3D,n.TEXTURE_3D,1,1),s.setClear(0,0,0,1),o.setClear(1),a.setClear(0),se(n.DEPTH_TEST),o.setFunc(Us),Jt(!1),Ft(Gv),se(n.CULL_FACE),Pt(ji);function se(I){u[I]!==!0&&(n.enable(I),u[I]=!0)}function Fe(I){u[I]!==!1&&(n.disable(I),u[I]=!1)}function Ve(I,re){return d[I]!==re?(n.bindFramebuffer(I,re),d[I]=re,I===n.DRAW_FRAMEBUFFER&&(d[n.FRAMEBUFFER]=re),I===n.FRAMEBUFFER&&(d[n.DRAW_FRAMEBUFFER]=re),!0):!1}function ke(I,re){let $=g,_e=!1;if(I){$=h.get(re),$===void 0&&($=[],h.set(re,$));let ae=I.textures;if($.length!==ae.length||$[0]!==n.COLOR_ATTACHMENT0){for(let K=0,we=ae.length;K<we;K++)$[K]=n.COLOR_ATTACHMENT0+K;$.length=ae.length,_e=!0}}else $[0]!==n.BACK&&($[0]=n.BACK,_e=!0);_e&&n.drawBuffers($)}function Ot(I){return x!==I?(n.useProgram(I),x=I,!0):!1}let it={[Xr]:n.FUNC_ADD,[xS]:n.FUNC_SUBTRACT,[MS]:n.FUNC_REVERSE_SUBTRACT};it[bS]=n.MIN,it[SS]=n.MAX;let bt={[ES]:n.ZERO,[wS]:n.ONE,[CS]:n.SRC_COLOR,[Hd]:n.SRC_ALPHA,[NS]:n.SRC_ALPHA_SATURATE,[IS]:n.DST_COLOR,[DS]:n.DST_ALPHA,[TS]:n.ONE_MINUS_SRC_COLOR,[zd]:n.ONE_MINUS_SRC_ALPHA,[RS]:n.ONE_MINUS_DST_COLOR,[AS]:n.ONE_MINUS_DST_ALPHA,[PS]:n.CONSTANT_COLOR,[OS]:n.ONE_MINUS_CONSTANT_COLOR,[FS]:n.CONSTANT_ALPHA,[LS]:n.ONE_MINUS_CONSTANT_ALPHA};function Pt(I,re,$,_e,ae,K,we,je,zt,St){if(I===ji){m===!0&&(Fe(n.BLEND),m=!1);return}if(m===!1&&(se(n.BLEND),m=!0),I!==_S){if(I!==p||St!==P){if((b!==Xr||D!==Xr)&&(n.blendEquation(n.FUNC_ADD),b=Xr,D=Xr),St)switch(I){case ks:n.blendFuncSeparate(n.ONE,n.ONE_MINUS_SRC_ALPHA,n.ONE,n.ONE_MINUS_SRC_ALPHA);break;case Xc:n.blendFunc(n.ONE,n.ONE);break;case jv:n.blendFuncSeparate(n.ZERO,n.ONE_MINUS_SRC_COLOR,n.ZERO,n.ONE);break;case Wv:n.blendFuncSeparate(n.DST_COLOR,n.ONE_MINUS_SRC_ALPHA,n.ZERO,n.ONE);break;default:Le("WebGLState: Invalid blending: ",I);break}else switch(I){case ks:n.blendFuncSeparate(n.SRC_ALPHA,n.ONE_MINUS_SRC_ALPHA,n.ONE,n.ONE_MINUS_SRC_ALPHA);break;case Xc:n.blendFuncSeparate(n.SRC_ALPHA,n.ONE,n.ONE,n.ONE);break;case jv:Le("WebGLState: SubtractiveBlending requires material.premultipliedAlpha = true");break;case Wv:Le("WebGLState: MultiplyBlending requires material.premultipliedAlpha = true");break;default:Le("WebGLState: Invalid blending: ",I);break}w=null,S=null,E=null,A=null,y.set(0,0,0),C=0,p=I,P=St}return}ae=ae||re,K=K||$,we=we||_e,(re!==b||ae!==D)&&(n.blendEquationSeparate(it[re],it[ae]),b=re,D=ae),($!==w||_e!==S||K!==E||we!==A)&&(n.blendFuncSeparate(bt[$],bt[_e],bt[K],bt[we]),w=$,S=_e,E=K,A=we),(je.equals(y)===!1||zt!==C)&&(n.blendColor(je.r,je.g,je.b,zt),y.copy(je),C=zt),p=I,P=!1}function et(I,re){I.side===Gi?Fe(n.CULL_FACE):se(n.CULL_FACE);let $=I.side===mn;re&&($=!$),Jt($),I.blending===ks&&I.transparent===!1?Pt(ji):Pt(I.blending,I.blendEquation,I.blendSrc,I.blendDst,I.blendEquationAlpha,I.blendSrcAlpha,I.blendDstAlpha,I.blendColor,I.blendAlpha,I.premultipliedAlpha),o.setFunc(I.depthFunc),o.setTest(I.depthTest),o.setMask(I.depthWrite),s.setMask(I.colorWrite);let _e=I.stencilWrite;a.setTest(_e),_e&&(a.setMask(I.stencilWriteMask),a.setFunc(I.stencilFunc,I.stencilRef,I.stencilFuncMask),a.setOp(I.stencilFail,I.stencilZFail,I.stencilZPass)),R(I.polygonOffset,I.polygonOffsetFactor,I.polygonOffsetUnits),I.alphaToCoverage===!0?se(n.SAMPLE_ALPHA_TO_COVERAGE):Fe(n.SAMPLE_ALPHA_TO_COVERAGE)}function Jt(I){T!==I&&(I?n.frontFace(n.CW):n.frontFace(n.CCW),T=I)}function Ft(I){I!==gS?(se(n.CULL_FACE),I!==F&&(I===Gv?n.cullFace(n.BACK):I===vS?n.cullFace(n.FRONT):n.cullFace(n.FRONT_AND_BACK))):Fe(n.CULL_FACE),F=I}function Un(I){I!==G&&(U&&n.lineWidth(I),G=I)}function R(I,re,$){I?(se(n.POLYGON_OFFSET_FILL),(W!==re||N!==$)&&(W=re,N=$,o.getReversed()&&(re=-re),n.polygonOffset(re,$))):Fe(n.POLYGON_OFFSET_FILL)}function Kt(I){I?se(n.SCISSOR_TEST):Fe(n.SCISSOR_TEST)}function rt(I){I===void 0&&(I=n.TEXTURE0+H-1),he!==I&&(n.activeTexture(I),he=I)}function It(I,re,$){$===void 0&&(he===null?$=n.TEXTURE0+H-1:$=he);let _e=Se[$];_e===void 0&&(_e={type:void 0,texture:void 0},Se[$]=_e),(_e.type!==I||_e.texture!==re)&&(he!==$&&(n.activeTexture($),he=$),n.bindTexture(I,re||ve[I]),_e.type=I,_e.texture=re)}function ue(){let I=Se[he];I!==void 0&&I.type!==void 0&&(n.bindTexture(I.type,null),I.type=void 0,I.texture=void 0)}function Ut(){try{n.compressedTexImage2D(...arguments)}catch(I){Le("WebGLState:",I)}}function M(){try{n.compressedTexImage3D(...arguments)}catch(I){Le("WebGLState:",I)}}function v(){try{n.texSubImage2D(...arguments)}catch(I){Le("WebGLState:",I)}}function L(){try{n.texSubImage3D(...arguments)}catch(I){Le("WebGLState:",I)}}function X(){try{n.compressedTexSubImage2D(...arguments)}catch(I){Le("WebGLState:",I)}}function Q(){try{n.compressedTexSubImage3D(...arguments)}catch(I){Le("WebGLState:",I)}}function ne(){try{n.texStorage2D(...arguments)}catch(I){Le("WebGLState:",I)}}function ce(){try{n.texStorage3D(...arguments)}catch(I){Le("WebGLState:",I)}}function j(){try{n.texImage2D(...arguments)}catch(I){Le("WebGLState:",I)}}function Z(){try{n.texImage3D(...arguments)}catch(I){Le("WebGLState:",I)}}function ye(I){return f[I]!==void 0?f[I]:n.getParameter(I)}function Me(I,re){f[I]!==re&&(n.pixelStorei(I,re),f[I]=re)}function oe(I){Mt.equals(I)===!1&&(n.scissor(I.x,I.y,I.z,I.w),Mt.copy(I))}function ie(I){$e.equals(I)===!1&&(n.viewport(I.x,I.y,I.z,I.w),$e.copy(I))}function Ue(I,re){let $=l.get(re);$===void 0&&($=new WeakMap,l.set(re,$));let _e=$.get(I);_e===void 0&&(_e=n.getUniformBlockIndex(re,I.name),$.set(I,_e))}function qe(I,re){let _e=l.get(re).get(I);c.get(re)!==_e&&(n.uniformBlockBinding(re,_e,I.__bindingPointIndex),c.set(re,_e))}function vt(){n.disable(n.BLEND),n.disable(n.CULL_FACE),n.disable(n.DEPTH_TEST),n.disable(n.POLYGON_OFFSET_FILL),n.disable(n.SCISSOR_TEST),n.disable(n.STENCIL_TEST),n.disable(n.SAMPLE_ALPHA_TO_COVERAGE),n.blendEquation(n.FUNC_ADD),n.blendFunc(n.ONE,n.ZERO),n.blendFuncSeparate(n.ONE,n.ZERO,n.ONE,n.ZERO),n.blendColor(0,0,0,0),n.colorMask(!0,!0,!0,!0),n.clearColor(0,0,0,0),n.depthMask(!0),n.depthFunc(n.LESS),o.setReversed(!1),n.clearDepth(1),n.stencilMask(4294967295),n.stencilFunc(n.ALWAYS,0,4294967295),n.stencilOp(n.KEEP,n.KEEP,n.KEEP),n.clearStencil(0),n.cullFace(n.BACK),n.frontFace(n.CCW),n.polygonOffset(0,0),n.activeTexture(n.TEXTURE0),n.bindFramebuffer(n.FRAMEBUFFER,null),n.bindFramebuffer(n.DRAW_FRAMEBUFFER,null),n.bindFramebuffer(n.READ_FRAMEBUFFER,null),n.useProgram(null),n.lineWidth(1),n.scissor(0,0,n.canvas.width,n.canvas.height),n.viewport(0,0,n.canvas.width,n.canvas.height),n.pixelStorei(n.PACK_ALIGNMENT,4),n.pixelStorei(n.UNPACK_ALIGNMENT,4),n.pixelStorei(n.UNPACK_FLIP_Y_WEBGL,!1),n.pixelStorei(n.UNPACK_PREMULTIPLY_ALPHA_WEBGL,!1),n.pixelStorei(n.UNPACK_COLORSPACE_CONVERSION_WEBGL,n.BROWSER_DEFAULT_WEBGL),n.pixelStorei(n.PACK_ROW_LENGTH,0),n.pixelStorei(n.PACK_SKIP_PIXELS,0),n.pixelStorei(n.PACK_SKIP_ROWS,0),n.pixelStorei(n.UNPACK_ROW_LENGTH,0),n.pixelStorei(n.UNPACK_IMAGE_HEIGHT,0),n.pixelStorei(n.UNPACK_SKIP_PIXELS,0),n.pixelStorei(n.UNPACK_SKIP_ROWS,0),n.pixelStorei(n.UNPACK_SKIP_IMAGES,0),u={},f={},he=null,Se={},d={},h=new WeakMap,g=[],x=null,m=!1,p=null,b=null,w=null,S=null,D=null,E=null,A=null,y=new ct(0,0,0),C=0,P=!1,T=null,F=null,G=null,W=null,N=null,Mt.set(0,0,n.canvas.width,n.canvas.height),$e.set(0,0,n.canvas.width,n.canvas.height),s.reset(),o.reset(),a.reset()}return{buffers:{color:s,depth:o,stencil:a},enable:se,disable:Fe,bindFramebuffer:Ve,drawBuffers:ke,useProgram:Ot,setBlending:Pt,setMaterial:et,setFlipSided:Jt,setCullFace:Ft,setLineWidth:Un,setPolygonOffset:R,setScissorTest:Kt,activeTexture:rt,bindTexture:It,unbindTexture:ue,compressedTexImage2D:Ut,compressedTexImage3D:M,texImage2D:j,texImage3D:Z,pixelStorei:Me,getParameter:ye,updateUBOMapping:Ue,uniformBlockBinding:qe,texStorage2D:ne,texStorage3D:ce,texSubImage2D:v,texSubImage3D:L,compressedTexSubImage2D:X,compressedTexSubImage3D:Q,scissor:oe,viewport:ie,reset:vt}}function R2(n,e,t,i,r,s,o){let a=e.has("WEBGL_multisampled_render_to_texture")?e.get("WEBGL_multisampled_render_to_texture"):null,c=typeof navigator>"u"?!1:/OculusBrowser/g.test(navigator.userAgent),l=new gt,u=new WeakMap,f=new Set,d,h=new WeakMap,g=!1;try{g=typeof OffscreenCanvas<"u"&&new OffscreenCanvas(1,1).getContext("2d")!==null}catch{}function x(M,v){return g?new OffscreenCanvas(M,v):Nc("canvas")}function m(M,v,L){let X=1,Q=Ut(M);if((Q.width>L||Q.height>L)&&(X=L/Math.max(Q.width,Q.height)),X<1)if(typeof HTMLImageElement<"u"&&M instanceof HTMLImageElement||typeof HTMLCanvasElement<"u"&&M instanceof HTMLCanvasElement||typeof ImageBitmap<"u"&&M instanceof ImageBitmap||typeof VideoFrame<"u"&&M instanceof VideoFrame){let ne=Math.floor(X*Q.width),ce=Math.floor(X*Q.height);d===void 0&&(d=x(ne,ce));let j=v?x(ne,ce):d;return j.width=ne,j.height=ce,j.getContext("2d").drawImage(M,0,0,ne,ce),Oe("WebGLRenderer: Texture has been resized from ("+Q.width+"x"+Q.height+") to ("+ne+"x"+ce+")."),j}else return"data"in M&&Oe("WebGLRenderer: Image in DataTexture is too big ("+Q.width+"x"+Q.height+")."),M;return M}function p(M){return M.generateMipmaps}function b(M){n.generateMipmap(M)}function w(M){return M.isWebGLCubeRenderTarget?n.TEXTURE_CUBE_MAP:M.isWebGL3DRenderTarget?n.TEXTURE_3D:M.isWebGLArrayRenderTarget||M.isCompressedArrayTexture?n.TEXTURE_2D_ARRAY:n.TEXTURE_2D}function S(M,v,L,X,Q,ne=!1){if(M!==null){if(n[M]!==void 0)return n[M];Oe("WebGLRenderer: Attempt to use non-existing WebGL internal format '"+M+"'")}let ce;X&&(ce=e.get("EXT_texture_norm16"),ce||Oe("WebGLRenderer: Unable to use normalized textures without EXT_texture_norm16 extension"));let j=v;if(v===n.RED&&(L===n.FLOAT&&(j=n.R32F),L===n.HALF_FLOAT&&(j=n.R16F),L===n.UNSIGNED_BYTE&&(j=n.R8),L===n.UNSIGNED_SHORT&&ce&&(j=ce.R16_EXT),L===n.SHORT&&ce&&(j=ce.R16_SNORM_EXT)),v===n.RED_INTEGER&&(L===n.UNSIGNED_BYTE&&(j=n.R8UI),L===n.UNSIGNED_SHORT&&(j=n.R16UI),L===n.UNSIGNED_INT&&(j=n.R32UI),L===n.BYTE&&(j=n.R8I),L===n.SHORT&&(j=n.R16I),L===n.INT&&(j=n.R32I)),v===n.RG&&(L===n.FLOAT&&(j=n.RG32F),L===n.HALF_FLOAT&&(j=n.RG16F),L===n.UNSIGNED_BYTE&&(j=n.RG8),L===n.UNSIGNED_SHORT&&ce&&(j=ce.RG16_EXT),L===n.SHORT&&ce&&(j=ce.RG16_SNORM_EXT)),v===n.RG_INTEGER&&(L===n.UNSIGNED_BYTE&&(j=n.RG8UI),L===n.UNSIGNED_SHORT&&(j=n.RG16UI),L===n.UNSIGNED_INT&&(j=n.RG32UI),L===n.BYTE&&(j=n.RG8I),L===n.SHORT&&(j=n.RG16I),L===n.INT&&(j=n.RG32I)),v===n.RGB_INTEGER&&(L===n.UNSIGNED_BYTE&&(j=n.RGB8UI),L===n.UNSIGNED_SHORT&&(j=n.RGB16UI),L===n.UNSIGNED_INT&&(j=n.RGB32UI),L===n.BYTE&&(j=n.RGB8I),L===n.SHORT&&(j=n.RGB16I),L===n.INT&&(j=n.RGB32I)),v===n.RGBA_INTEGER&&(L===n.UNSIGNED_BYTE&&(j=n.RGBA8UI),L===n.UNSIGNED_SHORT&&(j=n.RGBA16UI),L===n.UNSIGNED_INT&&(j=n.RGBA32UI),L===n.BYTE&&(j=n.RGBA8I),L===n.SHORT&&(j=n.RGBA16I),L===n.INT&&(j=n.RGBA32I)),v===n.RGB&&(L===n.UNSIGNED_SHORT&&ce&&(j=ce.RGB16_EXT),L===n.SHORT&&ce&&(j=ce.RGB16_SNORM_EXT),L===n.UNSIGNED_INT_5_9_9_9_REV&&(j=n.RGB9_E5),L===n.UNSIGNED_INT_10F_11F_11F_REV&&(j=n.R11F_G11F_B10F)),v===n.RGBA){let Z=ne?Rc:at.getTransfer(Q);L===n.FLOAT&&(j=n.RGBA32F),L===n.HALF_FLOAT&&(j=n.RGBA16F),L===n.UNSIGNED_BYTE&&(j=Z===xt?n.SRGB8_ALPHA8:n.RGBA8),L===n.UNSIGNED_SHORT&&ce&&(j=ce.RGBA16_EXT),L===n.SHORT&&ce&&(j=ce.RGBA16_SNORM_EXT),L===n.UNSIGNED_SHORT_4_4_4_4&&(j=n.RGBA4),L===n.UNSIGNED_SHORT_5_5_5_1&&(j=n.RGB5_A1)}return(j===n.R16F||j===n.R32F||j===n.RG16F||j===n.RG32F||j===n.RGBA16F||j===n.RGBA32F)&&e.get("EXT_color_buffer_float"),j}function D(M,v){let L;return M?v===null||v===Ei||v===ga?L=n.DEPTH24_STENCIL8:v===wi?L=n.DEPTH32F_STENCIL8:v===ma&&(L=n.DEPTH24_STENCIL8,Oe("DepthTexture: 16 bit depth attachment is not supported with stencil. Using 24-bit attachment.")):v===null||v===Ei||v===ga?L=n.DEPTH_COMPONENT24:v===wi?L=n.DEPTH_COMPONENT32F:v===ma&&(L=n.DEPTH_COMPONENT16),L}function E(M,v){return p(M)===!0||M.isFramebufferTexture&&M.minFilter!==ln&&M.minFilter!==pn?Math.log2(Math.max(v.width,v.height))+1:M.mipmaps!==void 0&&M.mipmaps.length>0?M.mipmaps.length:M.isCompressedTexture&&Array.isArray(M.image)?v.mipmaps.length:1}function A(M){let v=M.target;v.removeEventListener("dispose",A),C(v),v.isVideoTexture&&u.delete(v),v.isHTMLTexture&&f.delete(v)}function y(M){let v=M.target;v.removeEventListener("dispose",y),T(v)}function C(M){let v=i.get(M);if(v.__webglInit===void 0)return;let L=M.source,X=h.get(L);if(X){let Q=X[v.__cacheKey];Q.usedTimes--,Q.usedTimes===0&&P(M),Object.keys(X).length===0&&h.delete(L)}i.remove(M)}function P(M){let v=i.get(M);n.deleteTexture(v.__webglTexture);let L=M.source,X=h.get(L);delete X[v.__cacheKey],o.memory.textures--}function T(M){let v=i.get(M);if(M.depthTexture&&(M.depthTexture.dispose(),i.remove(M.depthTexture)),M.isWebGLCubeRenderTarget)for(let X=0;X<6;X++){if(Array.isArray(v.__webglFramebuffer[X]))for(let Q=0;Q<v.__webglFramebuffer[X].length;Q++)n.deleteFramebuffer(v.__webglFramebuffer[X][Q]);else n.deleteFramebuffer(v.__webglFramebuffer[X]);v.__webglDepthbuffer&&n.deleteRenderbuffer(v.__webglDepthbuffer[X])}else{if(Array.isArray(v.__webglFramebuffer))for(let X=0;X<v.__webglFramebuffer.length;X++)n.deleteFramebuffer(v.__webglFramebuffer[X]);else n.deleteFramebuffer(v.__webglFramebuffer);if(v.__webglDepthbuffer&&n.deleteRenderbuffer(v.__webglDepthbuffer),v.__webglMultisampledFramebuffer&&n.deleteFramebuffer(v.__webglMultisampledFramebuffer),v.__webglColorRenderbuffer)for(let X=0;X<v.__webglColorRenderbuffer.length;X++)v.__webglColorRenderbuffer[X]&&n.deleteRenderbuffer(v.__webglColorRenderbuffer[X]);v.__webglDepthRenderbuffer&&n.deleteRenderbuffer(v.__webglDepthRenderbuffer)}let L=M.textures;for(let X=0,Q=L.length;X<Q;X++){let ne=i.get(L[X]);ne.__webglTexture&&(n.deleteTexture(ne.__webglTexture),o.memory.textures--),i.remove(L[X])}i.remove(M)}let F=0;function G(){F=0}function W(){return F}function N(M){F=M}function H(){let M=F;return M>=r.maxTextures&&Oe("WebGLTextures: Trying to use "+M+" texture units while this GPU supports only "+r.maxTextures),F+=1,M}function U(M){let v=[];return v.push(M.wrapS),v.push(M.wrapT),v.push(M.wrapR||0),v.push(M.magFilter),v.push(M.minFilter),v.push(M.anisotropy),v.push(M.internalFormat),v.push(M.format),v.push(M.type),v.push(M.generateMipmaps),v.push(M.premultiplyAlpha),v.push(M.flipY),v.push(M.unpackAlignment),v.push(M.colorSpace),v.join()}function ee(M,v){let L=i.get(M);if(M.isVideoTexture&&It(M),M.isRenderTargetTexture===!1&&M.isExternalTexture!==!0&&M.version>0&&L.__version!==M.version){let X=M.image;if(X===null)Oe("WebGLRenderer: Texture marked for update but no image data found.");else if(X.complete===!1)Oe("WebGLRenderer: Texture marked for update but image is incomplete");else{Fe(L,M,v);return}}else M.isExternalTexture&&(L.__webglTexture=M.sourceTexture?M.sourceTexture:null);t.bindTexture(n.TEXTURE_2D,L.__webglTexture,n.TEXTURE0+v)}function te(M,v){let L=i.get(M);if(M.isRenderTargetTexture===!1&&M.version>0&&L.__version!==M.version){Fe(L,M,v);return}else M.isExternalTexture&&(L.__webglTexture=M.sourceTexture?M.sourceTexture:null);t.bindTexture(n.TEXTURE_2D_ARRAY,L.__webglTexture,n.TEXTURE0+v)}function he(M,v){let L=i.get(M);if(M.isRenderTargetTexture===!1&&M.version>0&&L.__version!==M.version){Fe(L,M,v);return}t.bindTexture(n.TEXTURE_3D,L.__webglTexture,n.TEXTURE0+v)}function Se(M,v){let L=i.get(M);if(M.isCubeDepthTexture!==!0&&M.version>0&&L.__version!==M.version){Ve(L,M,v);return}t.bindTexture(n.TEXTURE_CUBE_MAP,L.__webglTexture,n.TEXTURE0+v)}let De={[Zd]:n.REPEAT,[Bi]:n.CLAMP_TO_EDGE,[Jd]:n.MIRRORED_REPEAT},pt={[ln]:n.NEAREST,[BS]:n.NEAREST_MIPMAP_NEAREST,[Zc]:n.NEAREST_MIPMAP_LINEAR,[pn]:n.LINEAR,[Ef]:n.LINEAR_MIPMAP_NEAREST,[ns]:n.LINEAR_MIPMAP_LINEAR},Mt={[zS]:n.NEVER,[qS]:n.ALWAYS,[GS]:n.LESS,[ch]:n.LEQUAL,[jS]:n.EQUAL,[lh]:n.GEQUAL,[WS]:n.GREATER,[$S]:n.NOTEQUAL};function $e(M,v){if(v.type===wi&&e.has("OES_texture_float_linear")===!1&&(v.magFilter===pn||v.magFilter===Ef||v.magFilter===Zc||v.magFilter===ns||v.minFilter===pn||v.minFilter===Ef||v.minFilter===Zc||v.minFilter===ns)&&Oe("WebGLRenderer: Unable to use linear filtering with floating point textures. OES_texture_float_linear not supported on this device."),n.texParameteri(M,n.TEXTURE_WRAP_S,De[v.wrapS]),n.texParameteri(M,n.TEXTURE_WRAP_T,De[v.wrapT]),(M===n.TEXTURE_3D||M===n.TEXTURE_2D_ARRAY)&&n.texParameteri(M,n.TEXTURE_WRAP_R,De[v.wrapR]),n.texParameteri(M,n.TEXTURE_MAG_FILTER,pt[v.magFilter]),n.texParameteri(M,n.TEXTURE_MIN_FILTER,pt[v.minFilter]),v.compareFunction&&(n.texParameteri(M,n.TEXTURE_COMPARE_MODE,n.COMPARE_REF_TO_TEXTURE),n.texParameteri(M,n.TEXTURE_COMPARE_FUNC,Mt[v.compareFunction])),e.has("EXT_texture_filter_anisotropic")===!0){if(v.magFilter===ln||v.minFilter!==Zc&&v.minFilter!==ns||v.type===wi&&e.has("OES_texture_float_linear")===!1)return;if(v.anisotropy>1||i.get(v).__currentAnisotropy){let L=e.get("EXT_texture_filter_anisotropic");n.texParameterf(M,L.TEXTURE_MAX_ANISOTROPY_EXT,Math.min(v.anisotropy,r.getMaxAnisotropy())),i.get(v).__currentAnisotropy=v.anisotropy}}}function J(M,v){let L=!1;M.__webglInit===void 0&&(M.__webglInit=!0,v.addEventListener("dispose",A));let X=v.source,Q=h.get(X);Q===void 0&&(Q={},h.set(X,Q));let ne=U(v);if(ne!==M.__cacheKey){Q[ne]===void 0&&(Q[ne]={texture:n.createTexture(),usedTimes:0},o.memory.textures++,L=!0),Q[ne].usedTimes++;let ce=Q[M.__cacheKey];ce!==void 0&&(Q[M.__cacheKey].usedTimes--,ce.usedTimes===0&&P(v)),M.__cacheKey=ne,M.__webglTexture=Q[ne].texture}return L}function ve(M,v,L){return Math.floor(Math.floor(M/L)/v)}function se(M,v,L,X){let ne=M.updateRanges;if(ne.length===0)t.texSubImage2D(n.TEXTURE_2D,0,0,0,v.width,v.height,L,X,v.data);else{ne.sort((Me,oe)=>Me.start-oe.start);let ce=0;for(let Me=1;Me<ne.length;Me++){let oe=ne[ce],ie=ne[Me],Ue=oe.start+oe.count,qe=ve(ie.start,v.width,4),vt=ve(oe.start,v.width,4);ie.start<=Ue+1&&qe===vt&&ve(ie.start+ie.count-1,v.width,4)===qe?oe.count=Math.max(oe.count,ie.start+ie.count-oe.start):(++ce,ne[ce]=ie)}ne.length=ce+1;let j=t.getParameter(n.UNPACK_ROW_LENGTH),Z=t.getParameter(n.UNPACK_SKIP_PIXELS),ye=t.getParameter(n.UNPACK_SKIP_ROWS);t.pixelStorei(n.UNPACK_ROW_LENGTH,v.width);for(let Me=0,oe=ne.length;Me<oe;Me++){let ie=ne[Me],Ue=Math.floor(ie.start/4),qe=Math.ceil(ie.count/4),vt=Ue%v.width,I=Math.floor(Ue/v.width),re=qe,$=1;t.pixelStorei(n.UNPACK_SKIP_PIXELS,vt),t.pixelStorei(n.UNPACK_SKIP_ROWS,I),t.texSubImage2D(n.TEXTURE_2D,0,vt,I,re,$,L,X,v.data)}M.clearUpdateRanges(),t.pixelStorei(n.UNPACK_ROW_LENGTH,j),t.pixelStorei(n.UNPACK_SKIP_PIXELS,Z),t.pixelStorei(n.UNPACK_SKIP_ROWS,ye)}}function Fe(M,v,L){let X=n.TEXTURE_2D;(v.isDataArrayTexture||v.isCompressedArrayTexture)&&(X=n.TEXTURE_2D_ARRAY),v.isData3DTexture&&(X=n.TEXTURE_3D);let Q=J(M,v),ne=v.source;t.bindTexture(X,M.__webglTexture,n.TEXTURE0+L);let ce=i.get(ne);if(ne.version!==ce.__version||Q===!0){if(t.activeTexture(n.TEXTURE0+L),(typeof ImageBitmap<"u"&&v.image instanceof ImageBitmap)===!1){let $=at.getPrimaries(at.workingColorSpace),_e=v.colorSpace===Sr?null:at.getPrimaries(v.colorSpace),ae=v.colorSpace===Sr||$===_e?n.NONE:n.BROWSER_DEFAULT_WEBGL;t.pixelStorei(n.UNPACK_FLIP_Y_WEBGL,v.flipY),t.pixelStorei(n.UNPACK_PREMULTIPLY_ALPHA_WEBGL,v.premultiplyAlpha),t.pixelStorei(n.UNPACK_COLORSPACE_CONVERSION_WEBGL,ae)}t.pixelStorei(n.UNPACK_ALIGNMENT,v.unpackAlignment);let Z=m(v.image,!1,r.maxTextureSize);Z=ue(v,Z);let ye=s.convert(v.format,v.colorSpace),Me=s.convert(v.type),oe=S(v.internalFormat,ye,Me,v.normalized,v.colorSpace,v.isVideoTexture);$e(X,v);let ie,Ue=v.mipmaps,qe=v.isVideoTexture!==!0,vt=ce.__version===void 0||Q===!0,I=ne.dataReady,re=E(v,Z);if(v.isDepthTexture)oe=D(v.format===is,v.type),vt&&(qe?t.texStorage2D(n.TEXTURE_2D,1,oe,Z.width,Z.height):t.texImage2D(n.TEXTURE_2D,0,oe,Z.width,Z.height,0,ye,Me,null));else if(v.isDataTexture)if(Ue.length>0){qe&&vt&&t.texStorage2D(n.TEXTURE_2D,re,oe,Ue[0].width,Ue[0].height);for(let $=0,_e=Ue.length;$<_e;$++)ie=Ue[$],qe?I&&t.texSubImage2D(n.TEXTURE_2D,$,0,0,ie.width,ie.height,ye,Me,ie.data):t.texImage2D(n.TEXTURE_2D,$,oe,ie.width,ie.height,0,ye,Me,ie.data);v.generateMipmaps=!1}else qe?(vt&&t.texStorage2D(n.TEXTURE_2D,re,oe,Z.width,Z.height),I&&se(v,Z,ye,Me)):t.texImage2D(n.TEXTURE_2D,0,oe,Z.width,Z.height,0,ye,Me,Z.data);else if(v.isCompressedTexture)if(v.isCompressedArrayTexture){qe&&vt&&t.texStorage3D(n.TEXTURE_2D_ARRAY,re,oe,Ue[0].width,Ue[0].height,Z.depth);for(let $=0,_e=Ue.length;$<_e;$++)if(ie=Ue[$],v.format!==si)if(ye!==null)if(qe){if(I)if(v.layerUpdates.size>0){let ae=fy(ie.width,ie.height,v.format,v.type);for(let K of v.layerUpdates){let we=ie.data.subarray(K*ae/ie.data.BYTES_PER_ELEMENT,(K+1)*ae/ie.data.BYTES_PER_ELEMENT);t.compressedTexSubImage3D(n.TEXTURE_2D_ARRAY,$,0,0,K,ie.width,ie.height,1,ye,we)}v.clearLayerUpdates()}else t.compressedTexSubImage3D(n.TEXTURE_2D_ARRAY,$,0,0,0,ie.width,ie.height,Z.depth,ye,ie.data)}else t.compressedTexImage3D(n.TEXTURE_2D_ARRAY,$,oe,ie.width,ie.height,Z.depth,0,ie.data,0,0);else Oe("WebGLRenderer: Attempt to load unsupported compressed texture format in .uploadTexture()");else qe?I&&t.texSubImage3D(n.TEXTURE_2D_ARRAY,$,0,0,0,ie.width,ie.height,Z.depth,ye,Me,ie.data):t.texImage3D(n.TEXTURE_2D_ARRAY,$,oe,ie.width,ie.height,Z.depth,0,ye,Me,ie.data)}else{qe&&vt&&t.texStorage2D(n.TEXTURE_2D,re,oe,Ue[0].width,Ue[0].height);for(let $=0,_e=Ue.length;$<_e;$++)ie=Ue[$],v.format!==si?ye!==null?qe?I&&t.compressedTexSubImage2D(n.TEXTURE_2D,$,0,0,ie.width,ie.height,ye,ie.data):t.compressedTexImage2D(n.TEXTURE_2D,$,oe,ie.width,ie.height,0,ie.data):Oe("WebGLRenderer: Attempt to load unsupported compressed texture format in .uploadTexture()"):qe?I&&t.texSubImage2D(n.TEXTURE_2D,$,0,0,ie.width,ie.height,ye,Me,ie.data):t.texImage2D(n.TEXTURE_2D,$,oe,ie.width,ie.height,0,ye,Me,ie.data)}else if(v.isDataArrayTexture)if(qe){if(vt&&t.texStorage3D(n.TEXTURE_2D_ARRAY,re,oe,Z.width,Z.height,Z.depth),I)if(v.layerUpdates.size>0){let $=fy(Z.width,Z.height,v.format,v.type);for(let _e of v.layerUpdates){let ae=Z.data.subarray(_e*$/Z.data.BYTES_PER_ELEMENT,(_e+1)*$/Z.data.BYTES_PER_ELEMENT);t.texSubImage3D(n.TEXTURE_2D_ARRAY,0,0,0,_e,Z.width,Z.height,1,ye,Me,ae)}v.clearLayerUpdates()}else t.texSubImage3D(n.TEXTURE_2D_ARRAY,0,0,0,0,Z.width,Z.height,Z.depth,ye,Me,Z.data)}else t.texImage3D(n.TEXTURE_2D_ARRAY,0,oe,Z.width,Z.height,Z.depth,0,ye,Me,Z.data);else if(v.isData3DTexture)qe?(vt&&t.texStorage3D(n.TEXTURE_3D,re,oe,Z.width,Z.height,Z.depth),I&&t.texSubImage3D(n.TEXTURE_3D,0,0,0,0,Z.width,Z.height,Z.depth,ye,Me,Z.data)):t.texImage3D(n.TEXTURE_3D,0,oe,Z.width,Z.height,Z.depth,0,ye,Me,Z.data);else if(v.isFramebufferTexture){if(vt)if(qe)t.texStorage2D(n.TEXTURE_2D,re,oe,Z.width,Z.height);else{let $=Z.width,_e=Z.height;for(let ae=0;ae<re;ae++)t.texImage2D(n.TEXTURE_2D,ae,oe,$,_e,0,ye,Me,null),$>>=1,_e>>=1}}else if(v.isHTMLTexture){if("texElementImage2D"in n){let $=n.canvas;if($.hasAttribute("layoutsubtree")||$.setAttribute("layoutsubtree","true"),Z.parentNode!==$){$.appendChild(Z),f.add(v),$.onpaint=je=>{let zt=je.changedElements;for(let St of f)zt.includes(St.image)&&(St.needsUpdate=!0)},$.requestPaint();return}let _e=0,ae=n.RGBA,K=n.RGBA,we=n.UNSIGNED_BYTE;n.texElementImage2D(n.TEXTURE_2D,_e,ae,K,we,Z),n.texParameteri(n.TEXTURE_2D,n.TEXTURE_MIN_FILTER,n.LINEAR),n.texParameteri(n.TEXTURE_2D,n.TEXTURE_WRAP_S,n.CLAMP_TO_EDGE),n.texParameteri(n.TEXTURE_2D,n.TEXTURE_WRAP_T,n.CLAMP_TO_EDGE)}}else if(Ue.length>0){if(qe&&vt){let $=Ut(Ue[0]);t.texStorage2D(n.TEXTURE_2D,re,oe,$.width,$.height)}for(let $=0,_e=Ue.length;$<_e;$++)ie=Ue[$],qe?I&&t.texSubImage2D(n.TEXTURE_2D,$,0,0,ye,Me,ie):t.texImage2D(n.TEXTURE_2D,$,oe,ye,Me,ie);v.generateMipmaps=!1}else if(qe){if(vt){let $=Ut(Z);t.texStorage2D(n.TEXTURE_2D,re,oe,$.width,$.height)}I&&t.texSubImage2D(n.TEXTURE_2D,0,0,0,ye,Me,Z)}else t.texImage2D(n.TEXTURE_2D,0,oe,ye,Me,Z);p(v)&&b(X),ce.__version=ne.version,v.onUpdate&&v.onUpdate(v)}M.__version=v.version}function Ve(M,v,L){if(v.image.length!==6)return;let X=J(M,v),Q=v.source;t.bindTexture(n.TEXTURE_CUBE_MAP,M.__webglTexture,n.TEXTURE0+L);let ne=i.get(Q);if(Q.version!==ne.__version||X===!0){t.activeTexture(n.TEXTURE0+L);let ce=at.getPrimaries(at.workingColorSpace),j=v.colorSpace===Sr?null:at.getPrimaries(v.colorSpace),Z=v.colorSpace===Sr||ce===j?n.NONE:n.BROWSER_DEFAULT_WEBGL;t.pixelStorei(n.UNPACK_FLIP_Y_WEBGL,v.flipY),t.pixelStorei(n.UNPACK_PREMULTIPLY_ALPHA_WEBGL,v.premultiplyAlpha),t.pixelStorei(n.UNPACK_ALIGNMENT,v.unpackAlignment),t.pixelStorei(n.UNPACK_COLORSPACE_CONVERSION_WEBGL,Z);let ye=v.isCompressedTexture||v.image[0].isCompressedTexture,Me=v.image[0]&&v.image[0].isDataTexture,oe=[];for(let K=0;K<6;K++)!ye&&!Me?oe[K]=m(v.image[K],!0,r.maxCubemapSize):oe[K]=Me?v.image[K].image:v.image[K],oe[K]=ue(v,oe[K]);let ie=oe[0],Ue=s.convert(v.format,v.colorSpace),qe=s.convert(v.type),vt=S(v.internalFormat,Ue,qe,v.normalized,v.colorSpace),I=v.isVideoTexture!==!0,re=ne.__version===void 0||X===!0,$=Q.dataReady,_e=E(v,ie);$e(n.TEXTURE_CUBE_MAP,v);let ae;if(ye){I&&re&&t.texStorage2D(n.TEXTURE_CUBE_MAP,_e,vt,ie.width,ie.height);for(let K=0;K<6;K++){ae=oe[K].mipmaps;for(let we=0;we<ae.length;we++){let je=ae[we];v.format!==si?Ue!==null?I?$&&t.compressedTexSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+K,we,0,0,je.width,je.height,Ue,je.data):t.compressedTexImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+K,we,vt,je.width,je.height,0,je.data):Oe("WebGLRenderer: Attempt to load unsupported compressed texture format in .setTextureCube()"):I?$&&t.texSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+K,we,0,0,je.width,je.height,Ue,qe,je.data):t.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+K,we,vt,je.width,je.height,0,Ue,qe,je.data)}}}else{if(ae=v.mipmaps,I&&re){ae.length>0&&_e++;let K=Ut(oe[0]);t.texStorage2D(n.TEXTURE_CUBE_MAP,_e,vt,K.width,K.height)}for(let K=0;K<6;K++)if(Me){I?$&&t.texSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+K,0,0,0,oe[K].width,oe[K].height,Ue,qe,oe[K].data):t.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+K,0,vt,oe[K].width,oe[K].height,0,Ue,qe,oe[K].data);for(let we=0;we<ae.length;we++){let zt=ae[we].image[K].image;I?$&&t.texSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+K,we+1,0,0,zt.width,zt.height,Ue,qe,zt.data):t.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+K,we+1,vt,zt.width,zt.height,0,Ue,qe,zt.data)}}else{I?$&&t.texSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+K,0,0,0,Ue,qe,oe[K]):t.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+K,0,vt,Ue,qe,oe[K]);for(let we=0;we<ae.length;we++){let je=ae[we];I?$&&t.texSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+K,we+1,0,0,Ue,qe,je.image[K]):t.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+K,we+1,vt,Ue,qe,je.image[K])}}}p(v)&&b(n.TEXTURE_CUBE_MAP),ne.__version=Q.version,v.onUpdate&&v.onUpdate(v)}M.__version=v.version}function ke(M,v,L,X,Q,ne){let ce=s.convert(L.format,L.colorSpace),j=s.convert(L.type),Z=S(L.internalFormat,ce,j,L.normalized,L.colorSpace),ye=i.get(v),Me=i.get(L);if(Me.__renderTarget=v,!ye.__hasExternalTextures){let oe=Math.max(1,v.width>>ne),ie=Math.max(1,v.height>>ne);Q===n.TEXTURE_3D||Q===n.TEXTURE_2D_ARRAY?t.texImage3D(Q,ne,Z,oe,ie,v.depth,0,ce,j,null):t.texImage2D(Q,ne,Z,oe,ie,0,ce,j,null)}t.bindFramebuffer(n.FRAMEBUFFER,M),rt(v)?a.framebufferTexture2DMultisampleEXT(n.FRAMEBUFFER,X,Q,Me.__webglTexture,0,Kt(v)):(Q===n.TEXTURE_2D||Q>=n.TEXTURE_CUBE_MAP_POSITIVE_X&&Q<=n.TEXTURE_CUBE_MAP_NEGATIVE_Z)&&n.framebufferTexture2D(n.FRAMEBUFFER,X,Q,Me.__webglTexture,ne),t.bindFramebuffer(n.FRAMEBUFFER,null)}function Ot(M,v,L){if(n.bindRenderbuffer(n.RENDERBUFFER,M),v.depthBuffer){let X=v.depthTexture,Q=X&&X.isDepthTexture?X.type:null,ne=D(v.stencilBuffer,Q),ce=v.stencilBuffer?n.DEPTH_STENCIL_ATTACHMENT:n.DEPTH_ATTACHMENT;rt(v)?a.renderbufferStorageMultisampleEXT(n.RENDERBUFFER,Kt(v),ne,v.width,v.height):L?n.renderbufferStorageMultisample(n.RENDERBUFFER,Kt(v),ne,v.width,v.height):n.renderbufferStorage(n.RENDERBUFFER,ne,v.width,v.height),n.framebufferRenderbuffer(n.FRAMEBUFFER,ce,n.RENDERBUFFER,M)}else{let X=v.textures;for(let Q=0;Q<X.length;Q++){let ne=X[Q],ce=s.convert(ne.format,ne.colorSpace),j=s.convert(ne.type),Z=S(ne.internalFormat,ce,j,ne.normalized,ne.colorSpace);rt(v)?a.renderbufferStorageMultisampleEXT(n.RENDERBUFFER,Kt(v),Z,v.width,v.height):L?n.renderbufferStorageMultisample(n.RENDERBUFFER,Kt(v),Z,v.width,v.height):n.renderbufferStorage(n.RENDERBUFFER,Z,v.width,v.height)}}n.bindRenderbuffer(n.RENDERBUFFER,null)}function it(M,v,L){let X=v.isWebGLCubeRenderTarget===!0;if(t.bindFramebuffer(n.FRAMEBUFFER,M),!(v.depthTexture&&v.depthTexture.isDepthTexture))throw new Error("renderTarget.depthTexture must be an instance of THREE.DepthTexture");let Q=i.get(v.depthTexture);if(Q.__renderTarget=v,(!Q.__webglTexture||v.depthTexture.image.width!==v.width||v.depthTexture.image.height!==v.height)&&(v.depthTexture.image.width=v.width,v.depthTexture.image.height=v.height,v.depthTexture.needsUpdate=!0),X){if(Q.__webglInit===void 0&&(Q.__webglInit=!0,v.depthTexture.addEventListener("dispose",A)),Q.__webglTexture===void 0){Q.__webglTexture=n.createTexture(),t.bindTexture(n.TEXTURE_CUBE_MAP,Q.__webglTexture),$e(n.TEXTURE_CUBE_MAP,v.depthTexture);let ye=s.convert(v.depthTexture.format),Me=s.convert(v.depthTexture.type),oe;v.depthTexture.format===Vi?oe=n.DEPTH_COMPONENT24:v.depthTexture.format===is&&(oe=n.DEPTH24_STENCIL8);for(let ie=0;ie<6;ie++)n.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+ie,0,oe,v.width,v.height,0,ye,Me,null)}}else ee(v.depthTexture,0);let ne=Q.__webglTexture,ce=Kt(v),j=X?n.TEXTURE_CUBE_MAP_POSITIVE_X+L:n.TEXTURE_2D,Z=v.depthTexture.format===is?n.DEPTH_STENCIL_ATTACHMENT:n.DEPTH_ATTACHMENT;if(v.depthTexture.format===Vi)rt(v)?a.framebufferTexture2DMultisampleEXT(n.FRAMEBUFFER,Z,j,ne,0,ce):n.framebufferTexture2D(n.FRAMEBUFFER,Z,j,ne,0);else if(v.depthTexture.format===is)rt(v)?a.framebufferTexture2DMultisampleEXT(n.FRAMEBUFFER,Z,j,ne,0,ce):n.framebufferTexture2D(n.FRAMEBUFFER,Z,j,ne,0);else throw new Error("Unknown depthTexture format")}function bt(M){let v=i.get(M),L=M.isWebGLCubeRenderTarget===!0;if(v.__boundDepthTexture!==M.depthTexture){let X=M.depthTexture;if(v.__depthDisposeCallback&&v.__depthDisposeCallback(),X){let Q=()=>{delete v.__boundDepthTexture,delete v.__depthDisposeCallback,X.removeEventListener("dispose",Q)};X.addEventListener("dispose",Q),v.__depthDisposeCallback=Q}v.__boundDepthTexture=X}if(M.depthTexture&&!v.__autoAllocateDepthBuffer)if(L)for(let X=0;X<6;X++)it(v.__webglFramebuffer[X],M,X);else{let X=M.texture.mipmaps;X&&X.length>0?it(v.__webglFramebuffer[0],M,0):it(v.__webglFramebuffer,M,0)}else if(L){v.__webglDepthbuffer=[];for(let X=0;X<6;X++)if(t.bindFramebuffer(n.FRAMEBUFFER,v.__webglFramebuffer[X]),v.__webglDepthbuffer[X]===void 0)v.__webglDepthbuffer[X]=n.createRenderbuffer(),Ot(v.__webglDepthbuffer[X],M,!1);else{let Q=M.stencilBuffer?n.DEPTH_STENCIL_ATTACHMENT:n.DEPTH_ATTACHMENT,ne=v.__webglDepthbuffer[X];n.bindRenderbuffer(n.RENDERBUFFER,ne),n.framebufferRenderbuffer(n.FRAMEBUFFER,Q,n.RENDERBUFFER,ne)}}else{let X=M.texture.mipmaps;if(X&&X.length>0?t.bindFramebuffer(n.FRAMEBUFFER,v.__webglFramebuffer[0]):t.bindFramebuffer(n.FRAMEBUFFER,v.__webglFramebuffer),v.__webglDepthbuffer===void 0)v.__webglDepthbuffer=n.createRenderbuffer(),Ot(v.__webglDepthbuffer,M,!1);else{let Q=M.stencilBuffer?n.DEPTH_STENCIL_ATTACHMENT:n.DEPTH_ATTACHMENT,ne=v.__webglDepthbuffer;n.bindRenderbuffer(n.RENDERBUFFER,ne),n.framebufferRenderbuffer(n.FRAMEBUFFER,Q,n.RENDERBUFFER,ne)}}t.bindFramebuffer(n.FRAMEBUFFER,null)}function Pt(M,v,L){let X=i.get(M);v!==void 0&&ke(X.__webglFramebuffer,M,M.texture,n.COLOR_ATTACHMENT0,n.TEXTURE_2D,0),L!==void 0&&bt(M)}function et(M){let v=M.texture,L=i.get(M),X=i.get(v);M.addEventListener("dispose",y);let Q=M.textures,ne=M.isWebGLCubeRenderTarget===!0,ce=Q.length>1;if(ce||(X.__webglTexture===void 0&&(X.__webglTexture=n.createTexture()),X.__version=v.version,o.memory.textures++),ne){L.__webglFramebuffer=[];for(let j=0;j<6;j++)if(v.mipmaps&&v.mipmaps.length>0){L.__webglFramebuffer[j]=[];for(let Z=0;Z<v.mipmaps.length;Z++)L.__webglFramebuffer[j][Z]=n.createFramebuffer()}else L.__webglFramebuffer[j]=n.createFramebuffer()}else{if(v.mipmaps&&v.mipmaps.length>0){L.__webglFramebuffer=[];for(let j=0;j<v.mipmaps.length;j++)L.__webglFramebuffer[j]=n.createFramebuffer()}else L.__webglFramebuffer=n.createFramebuffer();if(ce)for(let j=0,Z=Q.length;j<Z;j++){let ye=i.get(Q[j]);ye.__webglTexture===void 0&&(ye.__webglTexture=n.createTexture(),o.memory.textures++)}if(M.samples>0&&rt(M)===!1){L.__webglMultisampledFramebuffer=n.createFramebuffer(),L.__webglColorRenderbuffer=[],t.bindFramebuffer(n.FRAMEBUFFER,L.__webglMultisampledFramebuffer);for(let j=0;j<Q.length;j++){let Z=Q[j];L.__webglColorRenderbuffer[j]=n.createRenderbuffer(),n.bindRenderbuffer(n.RENDERBUFFER,L.__webglColorRenderbuffer[j]);let ye=s.convert(Z.format,Z.colorSpace),Me=s.convert(Z.type),oe=S(Z.internalFormat,ye,Me,Z.normalized,Z.colorSpace,M.isXRRenderTarget===!0),ie=Kt(M);n.renderbufferStorageMultisample(n.RENDERBUFFER,ie,oe,M.width,M.height),n.framebufferRenderbuffer(n.FRAMEBUFFER,n.COLOR_ATTACHMENT0+j,n.RENDERBUFFER,L.__webglColorRenderbuffer[j])}n.bindRenderbuffer(n.RENDERBUFFER,null),M.depthBuffer&&(L.__webglDepthRenderbuffer=n.createRenderbuffer(),Ot(L.__webglDepthRenderbuffer,M,!0)),t.bindFramebuffer(n.FRAMEBUFFER,null)}}if(ne){t.bindTexture(n.TEXTURE_CUBE_MAP,X.__webglTexture),$e(n.TEXTURE_CUBE_MAP,v);for(let j=0;j<6;j++)if(v.mipmaps&&v.mipmaps.length>0)for(let Z=0;Z<v.mipmaps.length;Z++)ke(L.__webglFramebuffer[j][Z],M,v,n.COLOR_ATTACHMENT0,n.TEXTURE_CUBE_MAP_POSITIVE_X+j,Z);else ke(L.__webglFramebuffer[j],M,v,n.COLOR_ATTACHMENT0,n.TEXTURE_CUBE_MAP_POSITIVE_X+j,0);p(v)&&b(n.TEXTURE_CUBE_MAP),t.unbindTexture()}else if(ce){for(let j=0,Z=Q.length;j<Z;j++){let ye=Q[j],Me=i.get(ye),oe=n.TEXTURE_2D;(M.isWebGL3DRenderTarget||M.isWebGLArrayRenderTarget)&&(oe=M.isWebGL3DRenderTarget?n.TEXTURE_3D:n.TEXTURE_2D_ARRAY),t.bindTexture(oe,Me.__webglTexture),$e(oe,ye),ke(L.__webglFramebuffer,M,ye,n.COLOR_ATTACHMENT0+j,oe,0),p(ye)&&b(oe)}t.unbindTexture()}else{let j=n.TEXTURE_2D;if((M.isWebGL3DRenderTarget||M.isWebGLArrayRenderTarget)&&(j=M.isWebGL3DRenderTarget?n.TEXTURE_3D:n.TEXTURE_2D_ARRAY),t.bindTexture(j,X.__webglTexture),$e(j,v),v.mipmaps&&v.mipmaps.length>0)for(let Z=0;Z<v.mipmaps.length;Z++)ke(L.__webglFramebuffer[Z],M,v,n.COLOR_ATTACHMENT0,j,Z);else ke(L.__webglFramebuffer,M,v,n.COLOR_ATTACHMENT0,j,0);p(v)&&b(j),t.unbindTexture()}M.depthBuffer&&bt(M)}function Jt(M){let v=M.textures;for(let L=0,X=v.length;L<X;L++){let Q=v[L];if(p(Q)){let ne=w(M),ce=i.get(Q).__webglTexture;t.bindTexture(ne,ce),b(ne),t.unbindTexture()}}}let Ft=[],Un=[];function R(M){if(M.samples>0){if(rt(M)===!1){let v=M.textures,L=M.width,X=M.height,Q=n.COLOR_BUFFER_BIT,ne=M.stencilBuffer?n.DEPTH_STENCIL_ATTACHMENT:n.DEPTH_ATTACHMENT,ce=i.get(M),j=v.length>1;if(j)for(let ye=0;ye<v.length;ye++)t.bindFramebuffer(n.FRAMEBUFFER,ce.__webglMultisampledFramebuffer),n.framebufferRenderbuffer(n.FRAMEBUFFER,n.COLOR_ATTACHMENT0+ye,n.RENDERBUFFER,null),t.bindFramebuffer(n.FRAMEBUFFER,ce.__webglFramebuffer),n.framebufferTexture2D(n.DRAW_FRAMEBUFFER,n.COLOR_ATTACHMENT0+ye,n.TEXTURE_2D,null,0);t.bindFramebuffer(n.READ_FRAMEBUFFER,ce.__webglMultisampledFramebuffer);let Z=M.texture.mipmaps;Z&&Z.length>0?t.bindFramebuffer(n.DRAW_FRAMEBUFFER,ce.__webglFramebuffer[0]):t.bindFramebuffer(n.DRAW_FRAMEBUFFER,ce.__webglFramebuffer);for(let ye=0;ye<v.length;ye++){if(M.resolveDepthBuffer&&(M.depthBuffer&&(Q|=n.DEPTH_BUFFER_BIT),M.stencilBuffer&&M.resolveStencilBuffer&&(Q|=n.STENCIL_BUFFER_BIT)),j){n.framebufferRenderbuffer(n.READ_FRAMEBUFFER,n.COLOR_ATTACHMENT0,n.RENDERBUFFER,ce.__webglColorRenderbuffer[ye]);let Me=i.get(v[ye]).__webglTexture;n.framebufferTexture2D(n.DRAW_FRAMEBUFFER,n.COLOR_ATTACHMENT0,n.TEXTURE_2D,Me,0)}n.blitFramebuffer(0,0,L,X,0,0,L,X,Q,n.NEAREST),c===!0&&(Ft.length=0,Un.length=0,Ft.push(n.COLOR_ATTACHMENT0+ye),M.depthBuffer&&M.resolveDepthBuffer===!1&&(Ft.push(ne),Un.push(ne),n.invalidateFramebuffer(n.DRAW_FRAMEBUFFER,Un)),n.invalidateFramebuffer(n.READ_FRAMEBUFFER,Ft))}if(t.bindFramebuffer(n.READ_FRAMEBUFFER,null),t.bindFramebuffer(n.DRAW_FRAMEBUFFER,null),j)for(let ye=0;ye<v.length;ye++){t.bindFramebuffer(n.FRAMEBUFFER,ce.__webglMultisampledFramebuffer),n.framebufferRenderbuffer(n.FRAMEBUFFER,n.COLOR_ATTACHMENT0+ye,n.RENDERBUFFER,ce.__webglColorRenderbuffer[ye]);let Me=i.get(v[ye]).__webglTexture;t.bindFramebuffer(n.FRAMEBUFFER,ce.__webglFramebuffer),n.framebufferTexture2D(n.DRAW_FRAMEBUFFER,n.COLOR_ATTACHMENT0+ye,n.TEXTURE_2D,Me,0)}t.bindFramebuffer(n.DRAW_FRAMEBUFFER,ce.__webglMultisampledFramebuffer)}else if(M.depthBuffer&&M.resolveDepthBuffer===!1&&c){let v=M.stencilBuffer?n.DEPTH_STENCIL_ATTACHMENT:n.DEPTH_ATTACHMENT;n.invalidateFramebuffer(n.DRAW_FRAMEBUFFER,[v])}}}function Kt(M){return Math.min(r.maxSamples,M.samples)}function rt(M){let v=i.get(M);return M.samples>0&&e.has("WEBGL_multisampled_render_to_texture")===!0&&v.__useRenderToTexture!==!1}function It(M){let v=o.render.frame;u.get(M)!==v&&(u.set(M,v),M.update())}function ue(M,v){let L=M.colorSpace,X=M.format,Q=M.type;return M.isCompressedTexture===!0||M.isVideoTexture===!0||L!==Ic&&L!==Sr&&(at.getTransfer(L)===xt?(X!==si||Q!==kn)&&Oe("WebGLTextures: sRGB encoded textures have to use RGBAFormat and UnsignedByteType."):Le("WebGLTextures: Unsupported texture color space:",L)),v}function Ut(M){return typeof HTMLImageElement<"u"&&M instanceof HTMLImageElement?(l.width=M.naturalWidth||M.width,l.height=M.naturalHeight||M.height):typeof VideoFrame<"u"&&M instanceof VideoFrame?(l.width=M.displayWidth,l.height=M.displayHeight):(l.width=M.width,l.height=M.height),l}this.allocateTextureUnit=H,this.resetTextureUnits=G,this.getTextureUnits=W,this.setTextureUnits=N,this.setTexture2D=ee,this.setTexture2DArray=te,this.setTexture3D=he,this.setTextureCube=Se,this.rebindTextures=Pt,this.setupRenderTarget=et,this.updateRenderTargetMipmap=Jt,this.updateMultisampleRenderTarget=R,this.setupDepthRenderbuffer=bt,this.setupFrameBufferTexture=ke,this.useMultisampledRTT=rt,this.isReversedDepthBuffer=function(){return t.buffers.depth.getReversed()}}function N2(n,e){function t(i,r=Sr){let s,o=at.getTransfer(r);if(i===kn)return n.UNSIGNED_BYTE;if(i===Cf)return n.UNSIGNED_SHORT_4_4_4_4;if(i===Tf)return n.UNSIGNED_SHORT_5_5_5_1;if(i===ny)return n.UNSIGNED_INT_5_9_9_9_REV;if(i===iy)return n.UNSIGNED_INT_10F_11F_11F_REV;if(i===ey)return n.BYTE;if(i===ty)return n.SHORT;if(i===ma)return n.UNSIGNED_SHORT;if(i===wf)return n.INT;if(i===Ei)return n.UNSIGNED_INT;if(i===wi)return n.FLOAT;if(i===Wi)return n.HALF_FLOAT;if(i===ry)return n.ALPHA;if(i===sy)return n.RGB;if(i===si)return n.RGBA;if(i===Vi)return n.DEPTH_COMPONENT;if(i===is)return n.DEPTH_STENCIL;if(i===oy)return n.RED;if(i===Df)return n.RED_INTEGER;if(i===rs)return n.RG;if(i===Af)return n.RG_INTEGER;if(i===If)return n.RGBA_INTEGER;if(i===Jc||i===Kc||i===Qc||i===el)if(o===xt)if(s=e.get("WEBGL_compressed_texture_s3tc_srgb"),s!==null){if(i===Jc)return s.COMPRESSED_SRGB_S3TC_DXT1_EXT;if(i===Kc)return s.COMPRESSED_SRGB_ALPHA_S3TC_DXT1_EXT;if(i===Qc)return s.COMPRESSED_SRGB_ALPHA_S3TC_DXT3_EXT;if(i===el)return s.COMPRESSED_SRGB_ALPHA_S3TC_DXT5_EXT}else return null;else if(s=e.get("WEBGL_compressed_texture_s3tc"),s!==null){if(i===Jc)return s.COMPRESSED_RGB_S3TC_DXT1_EXT;if(i===Kc)return s.COMPRESSED_RGBA_S3TC_DXT1_EXT;if(i===Qc)return s.COMPRESSED_RGBA_S3TC_DXT3_EXT;if(i===el)return s.COMPRESSED_RGBA_S3TC_DXT5_EXT}else return null;if(i===Rf||i===Nf||i===Pf||i===Of)if(s=e.get("WEBGL_compressed_texture_pvrtc"),s!==null){if(i===Rf)return s.COMPRESSED_RGB_PVRTC_4BPPV1_IMG;if(i===Nf)return s.COMPRESSED_RGB_PVRTC_2BPPV1_IMG;if(i===Pf)return s.COMPRESSED_RGBA_PVRTC_4BPPV1_IMG;if(i===Of)return s.COMPRESSED_RGBA_PVRTC_2BPPV1_IMG}else return null;if(i===Ff||i===Lf||i===kf||i===Uf||i===Bf||i===tl||i===Vf)if(s=e.get("WEBGL_compressed_texture_etc"),s!==null){if(i===Ff||i===Lf)return o===xt?s.COMPRESSED_SRGB8_ETC2:s.COMPRESSED_RGB8_ETC2;if(i===kf)return o===xt?s.COMPRESSED_SRGB8_ALPHA8_ETC2_EAC:s.COMPRESSED_RGBA8_ETC2_EAC;if(i===Uf)return s.COMPRESSED_R11_EAC;if(i===Bf)return s.COMPRESSED_SIGNED_R11_EAC;if(i===tl)return s.COMPRESSED_RG11_EAC;if(i===Vf)return s.COMPRESSED_SIGNED_RG11_EAC}else return null;if(i===Hf||i===zf||i===Gf||i===jf||i===Wf||i===$f||i===qf||i===Xf||i===Yf||i===Zf||i===Jf||i===Kf||i===Qf||i===eh)if(s=e.get("WEBGL_compressed_texture_astc"),s!==null){if(i===Hf)return o===xt?s.COMPRESSED_SRGB8_ALPHA8_ASTC_4x4_KHR:s.COMPRESSED_RGBA_ASTC_4x4_KHR;if(i===zf)return o===xt?s.COMPRESSED_SRGB8_ALPHA8_ASTC_5x4_KHR:s.COMPRESSED_RGBA_ASTC_5x4_KHR;if(i===Gf)return o===xt?s.COMPRESSED_SRGB8_ALPHA8_ASTC_5x5_KHR:s.COMPRESSED_RGBA_ASTC_5x5_KHR;if(i===jf)return o===xt?s.COMPRESSED_SRGB8_ALPHA8_ASTC_6x5_KHR:s.COMPRESSED_RGBA_ASTC_6x5_KHR;if(i===Wf)return o===xt?s.COMPRESSED_SRGB8_ALPHA8_ASTC_6x6_KHR:s.COMPRESSED_RGBA_ASTC_6x6_KHR;if(i===$f)return o===xt?s.COMPRESSED_SRGB8_ALPHA8_ASTC_8x5_KHR:s.COMPRESSED_RGBA_ASTC_8x5_KHR;if(i===qf)return o===xt?s.COMPRESSED_SRGB8_ALPHA8_ASTC_8x6_KHR:s.COMPRESSED_RGBA_ASTC_8x6_KHR;if(i===Xf)return o===xt?s.COMPRESSED_SRGB8_ALPHA8_ASTC_8x8_KHR:s.COMPRESSED_RGBA_ASTC_8x8_KHR;if(i===Yf)return o===xt?s.COMPRESSED_SRGB8_ALPHA8_ASTC_10x5_KHR:s.COMPRESSED_RGBA_ASTC_10x5_KHR;if(i===Zf)return o===xt?s.COMPRESSED_SRGB8_ALPHA8_ASTC_10x6_KHR:s.COMPRESSED_RGBA_ASTC_10x6_KHR;if(i===Jf)return o===xt?s.COMPRESSED_SRGB8_ALPHA8_ASTC_10x8_KHR:s.COMPRESSED_RGBA_ASTC_10x8_KHR;if(i===Kf)return o===xt?s.COMPRESSED_SRGB8_ALPHA8_ASTC_10x10_KHR:s.COMPRESSED_RGBA_ASTC_10x10_KHR;if(i===Qf)return o===xt?s.COMPRESSED_SRGB8_ALPHA8_ASTC_12x10_KHR:s.COMPRESSED_RGBA_ASTC_12x10_KHR;if(i===eh)return o===xt?s.COMPRESSED_SRGB8_ALPHA8_ASTC_12x12_KHR:s.COMPRESSED_RGBA_ASTC_12x12_KHR}else return null;if(i===th||i===nh||i===ih)if(s=e.get("EXT_texture_compression_bptc"),s!==null){if(i===th)return o===xt?s.COMPRESSED_SRGB_ALPHA_BPTC_UNORM_EXT:s.COMPRESSED_RGBA_BPTC_UNORM_EXT;if(i===nh)return s.COMPRESSED_RGB_BPTC_SIGNED_FLOAT_EXT;if(i===ih)return s.COMPRESSED_RGB_BPTC_UNSIGNED_FLOAT_EXT}else return null;if(i===rh||i===sh||i===nl||i===oh)if(s=e.get("EXT_texture_compression_rgtc"),s!==null){if(i===rh)return s.COMPRESSED_RED_RGTC1_EXT;if(i===sh)return s.COMPRESSED_SIGNED_RED_RGTC1_EXT;if(i===nl)return s.COMPRESSED_RED_GREEN_RGTC2_EXT;if(i===oh)return s.COMPRESSED_SIGNED_RED_GREEN_RGTC2_EXT}else return null;return i===ga?n.UNSIGNED_INT_24_8:n[i]!==void 0?n[i]:null}return{convert:t}}var P2=`
void main() {

	gl_Position = vec4( position, 1.0 );

}`,O2=`
uniform sampler2DArray depthColor;
uniform float depthWidth;
uniform float depthHeight;

void main() {

	vec2 coord = vec2( gl_FragCoord.x / depthWidth, gl_FragCoord.y / depthHeight );

	if ( coord.x >= 1.0 ) {

		gl_FragDepth = texture( depthColor, vec3( coord.x - 1.0, coord.y, 1 ) ).r;

	} else {

		gl_FragDepth = texture( depthColor, vec3( coord.x, coord.y, 0 ) ).r;

	}

}`,Cy=class{constructor(){this.texture=null,this.mesh=null,this.depthNear=0,this.depthFar=0}init(e,t){if(this.texture===null){let i=new Hc(e.texture);(e.depthNear!==t.depthNear||e.depthFar!==t.depthFar)&&(this.depthNear=e.depthNear,this.depthFar=e.depthFar),this.texture=i}}getMesh(e){if(this.texture!==null&&this.mesh===null){let t=e.cameras[0].viewport,i=new Xn({vertexShader:P2,fragmentShader:O2,uniforms:{depthColor:{value:this.texture},depthWidth:{value:t.z},depthHeight:{value:t.w}}});this.mesh=new tn(new zc(20,20),i)}return this.mesh}reset(){this.texture=null,this.mesh=null}getDepthTexture(){return this.texture}},Ty=class extends Hi{constructor(e,t){super();let i=this,r=null,s=1,o=null,a="local-floor",c=1,l=null,u=null,f=null,d=null,h=null,g=null,x=typeof XRWebGLBinding<"u",m=new Cy,p={},b=t.getContextAttributes(),w=null,S=null,D=[],E=[],A=new gt,y=null,C=new hn;C.viewport=new kt;let P=new hn;P.viewport=new kt;let T=[C,P],F=new xf,G=null,W=null;this.cameraAutoUpdate=!0,this.enabled=!1,this.isPresenting=!1,this.getController=function(J){let ve=D[J];return ve===void 0&&(ve=new oa,D[J]=ve),ve.getTargetRaySpace()},this.getControllerGrip=function(J){let ve=D[J];return ve===void 0&&(ve=new oa,D[J]=ve),ve.getGripSpace()},this.getHand=function(J){let ve=D[J];return ve===void 0&&(ve=new oa,D[J]=ve),ve.getHandSpace()};function N(J){let ve=E.indexOf(J.inputSource);if(ve===-1)return;let se=D[ve];se!==void 0&&(se.update(J.inputSource,J.frame,l||o),se.dispatchEvent({type:J.type,data:J.inputSource}))}function H(){r.removeEventListener("select",N),r.removeEventListener("selectstart",N),r.removeEventListener("selectend",N),r.removeEventListener("squeeze",N),r.removeEventListener("squeezestart",N),r.removeEventListener("squeezeend",N),r.removeEventListener("end",H),r.removeEventListener("inputsourceschange",U);for(let J=0;J<D.length;J++){let ve=E[J];ve!==null&&(E[J]=null,D[J].disconnect(ve))}G=null,W=null,m.reset();for(let J in p)delete p[J];e.setRenderTarget(w),h=null,d=null,f=null,r=null,S=null,$e.stop(),i.isPresenting=!1,e.setPixelRatio(y),e.setSize(A.width,A.height,!1),i.dispatchEvent({type:"sessionend"})}this.setFramebufferScaleFactor=function(J){s=J,i.isPresenting===!0&&Oe("WebXRManager: Cannot change framebuffer scale while presenting.")},this.setReferenceSpaceType=function(J){a=J,i.isPresenting===!0&&Oe("WebXRManager: Cannot change reference space type while presenting.")},this.getReferenceSpace=function(){return l||o},this.setReferenceSpace=function(J){l=J},this.getBaseLayer=function(){return d!==null?d:h},this.getBinding=function(){return f===null&&x&&(f=new XRWebGLBinding(r,t)),f},this.getFrame=function(){return g},this.getSession=function(){return r},this.setSession=function(J){return qs(this,null,function*(){if(r=J,r!==null){if(w=e.getRenderTarget(),r.addEventListener("select",N),r.addEventListener("selectstart",N),r.addEventListener("selectend",N),r.addEventListener("squeeze",N),r.addEventListener("squeezestart",N),r.addEventListener("squeezeend",N),r.addEventListener("end",H),r.addEventListener("inputsourceschange",U),b.xrCompatible!==!0&&(yield t.makeXRCompatible()),y=e.getPixelRatio(),e.getSize(A),x&&"createProjectionLayer"in XRWebGLBinding.prototype){let se=null,Fe=null,Ve=null;b.depth&&(Ve=b.stencil?t.DEPTH24_STENCIL8:t.DEPTH_COMPONENT24,se=b.stencil?is:Vi,Fe=b.stencil?ga:Ei);let ke={colorFormat:t.RGBA8,depthFormat:Ve,scaleFactor:s};f=this.getBinding(),d=f.createProjectionLayer(ke),r.updateRenderState({layers:[d]}),e.setPixelRatio(1),e.setSize(d.textureWidth,d.textureHeight,!1),S=new qn(d.textureWidth,d.textureHeight,{format:si,type:kn,depthTexture:new br(d.textureWidth,d.textureHeight,Fe,void 0,void 0,void 0,void 0,void 0,void 0,se),stencilBuffer:b.stencil,colorSpace:e.outputColorSpace,samples:b.antialias?4:0,resolveDepthBuffer:d.ignoreDepthValues===!1,resolveStencilBuffer:d.ignoreDepthValues===!1})}else{let se={antialias:b.antialias,alpha:!0,depth:b.depth,stencil:b.stencil,framebufferScaleFactor:s};h=new XRWebGLLayer(r,t,se),r.updateRenderState({baseLayer:h}),e.setPixelRatio(1),e.setSize(h.framebufferWidth,h.framebufferHeight,!1),S=new qn(h.framebufferWidth,h.framebufferHeight,{format:si,type:kn,colorSpace:e.outputColorSpace,stencilBuffer:b.stencil,resolveDepthBuffer:h.ignoreDepthValues===!1,resolveStencilBuffer:h.ignoreDepthValues===!1})}S.isXRRenderTarget=!0,this.setFoveation(c),l=null,o=yield r.requestReferenceSpace(a),$e.setContext(r),$e.start(),i.isPresenting=!0,i.dispatchEvent({type:"sessionstart"})}})},this.getEnvironmentBlendMode=function(){if(r!==null)return r.environmentBlendMode},this.getDepthTexture=function(){return m.getDepthTexture()};function U(J){for(let ve=0;ve<J.removed.length;ve++){let se=J.removed[ve],Fe=E.indexOf(se);Fe>=0&&(E[Fe]=null,D[Fe].disconnect(se))}for(let ve=0;ve<J.added.length;ve++){let se=J.added[ve],Fe=E.indexOf(se);if(Fe===-1){for(let ke=0;ke<D.length;ke++)if(ke>=E.length){E.push(se),Fe=ke;break}else if(E[ke]===null){E[ke]=se,Fe=ke;break}if(Fe===-1)break}let Ve=D[Fe];Ve&&Ve.connect(se)}}let ee=new k,te=new k;function he(J,ve,se){ee.setFromMatrixPosition(ve.matrixWorld),te.setFromMatrixPosition(se.matrixWorld);let Fe=ee.distanceTo(te),Ve=ve.projectionMatrix.elements,ke=se.projectionMatrix.elements,Ot=Ve[14]/(Ve[10]-1),it=Ve[14]/(Ve[10]+1),bt=(Ve[9]+1)/Ve[5],Pt=(Ve[9]-1)/Ve[5],et=(Ve[8]-1)/Ve[0],Jt=(ke[8]+1)/ke[0],Ft=Ot*et,Un=Ot*Jt,R=Fe/(-et+Jt),Kt=R*-et;if(ve.matrixWorld.decompose(J.position,J.quaternion,J.scale),J.translateX(Kt),J.translateZ(R),J.matrixWorld.compose(J.position,J.quaternion,J.scale),J.matrixWorldInverse.copy(J.matrixWorld).invert(),Ve[10]===-1)J.projectionMatrix.copy(ve.projectionMatrix),J.projectionMatrixInverse.copy(ve.projectionMatrixInverse);else{let rt=Ot+R,It=it+R,ue=Ft-Kt,Ut=Un+(Fe-Kt),M=bt*it/It*rt,v=Pt*it/It*rt;J.projectionMatrix.makePerspective(ue,Ut,M,v,rt,It),J.projectionMatrixInverse.copy(J.projectionMatrix).invert()}}function Se(J,ve){ve===null?J.matrixWorld.copy(J.matrix):J.matrixWorld.multiplyMatrices(ve.matrixWorld,J.matrix),J.matrixWorldInverse.copy(J.matrixWorld).invert()}this.updateCamera=function(J){if(r===null)return;let ve=J.near,se=J.far;m.texture!==null&&(m.depthNear>0&&(ve=m.depthNear),m.depthFar>0&&(se=m.depthFar)),F.near=P.near=C.near=ve,F.far=P.far=C.far=se,(G!==F.near||W!==F.far)&&(r.updateRenderState({depthNear:F.near,depthFar:F.far}),G=F.near,W=F.far),F.layers.mask=J.layers.mask|6,C.layers.mask=F.layers.mask&-5,P.layers.mask=F.layers.mask&-3;let Fe=J.parent,Ve=F.cameras;Se(F,Fe);for(let ke=0;ke<Ve.length;ke++)Se(Ve[ke],Fe);Ve.length===2?he(F,C,P):F.projectionMatrix.copy(C.projectionMatrix),De(J,F,Fe)};function De(J,ve,se){se===null?J.matrix.copy(ve.matrixWorld):(J.matrix.copy(se.matrixWorld),J.matrix.invert(),J.matrix.multiply(ve.matrixWorld)),J.matrix.decompose(J.position,J.quaternion,J.scale),J.updateMatrixWorld(!0),J.projectionMatrix.copy(ve.projectionMatrix),J.projectionMatrixInverse.copy(ve.projectionMatrixInverse),J.isPerspectiveCamera&&(J.fov=ef*2*Math.atan(1/J.projectionMatrix.elements[5]),J.zoom=1)}this.getCamera=function(){return F},this.getFoveation=function(){if(!(d===null&&h===null))return c},this.setFoveation=function(J){c=J,d!==null&&(d.fixedFoveation=J),h!==null&&h.fixedFoveation!==void 0&&(h.fixedFoveation=J)},this.hasDepthSensing=function(){return m.texture!==null},this.getDepthSensingMesh=function(){return m.getMesh(F)},this.getCameraTexture=function(J){return p[J]};let pt=null;function Mt(J,ve){if(u=ve.getViewerPose(l||o),g=ve,u!==null){let se=u.views;h!==null&&(e.setRenderTargetFramebuffer(S,h.framebuffer),e.setRenderTarget(S));let Fe=!1;se.length!==F.cameras.length&&(F.cameras.length=0,Fe=!0);for(let it=0;it<se.length;it++){let bt=se[it],Pt=null;if(h!==null)Pt=h.getViewport(bt);else{let Jt=f.getViewSubImage(d,bt);Pt=Jt.viewport,it===0&&(e.setRenderTargetTextures(S,Jt.colorTexture,Jt.depthStencilTexture),e.setRenderTarget(S))}let et=T[it];et===void 0&&(et=new hn,et.layers.enable(it),et.viewport=new kt,T[it]=et),et.matrix.fromArray(bt.transform.matrix),et.matrix.decompose(et.position,et.quaternion,et.scale),et.projectionMatrix.fromArray(bt.projectionMatrix),et.projectionMatrixInverse.copy(et.projectionMatrix).invert(),et.viewport.set(Pt.x,Pt.y,Pt.width,Pt.height),it===0&&(F.matrix.copy(et.matrix),F.matrix.decompose(F.position,F.quaternion,F.scale)),Fe===!0&&F.cameras.push(et)}let Ve=r.enabledFeatures;if(Ve&&Ve.includes("depth-sensing")&&r.depthUsage=="gpu-optimized"&&x){f=i.getBinding();let it=f.getDepthInformation(se[0]);it&&it.isValid&&it.texture&&m.init(it,r.renderState)}if(Ve&&Ve.includes("camera-access")&&x){e.state.unbindTexture(),f=i.getBinding();for(let it=0;it<se.length;it++){let bt=se[it].camera;if(bt){let Pt=p[bt];Pt||(Pt=new Hc,p[bt]=Pt);let et=f.getCameraImage(bt);Pt.sourceTexture=et}}}}for(let se=0;se<D.length;se++){let Fe=E[se],Ve=D[se];Fe!==null&&Ve!==void 0&&Ve.update(Fe,ve,l||o)}pt&&pt(J,ve),ve.detectedPlanes&&i.dispatchEvent({type:"planesdetected",data:ve}),g=null}let $e=new bE;$e.setAnimationLoop(Mt),this.setAnimationLoop=function(J){pt=J},this.dispose=function(){}}},F2=new Lt,DE=new Be;DE.set(-1,0,0,0,1,0,0,0,1);function L2(n,e){function t(m,p){m.matrixAutoUpdate===!0&&m.updateMatrix(),p.value.copy(m.matrix)}function i(m,p){p.color.getRGB(m.fogColor.value,ly(n)),p.isFog?(m.fogNear.value=p.near,m.fogFar.value=p.far):p.isFogExp2&&(m.fogDensity.value=p.density)}function r(m,p,b,w,S){p.isNodeMaterial?p.uniformsNeedUpdate=!1:p.isMeshBasicMaterial?s(m,p):p.isMeshLambertMaterial?(s(m,p),p.envMap&&(m.envMapIntensity.value=p.envMapIntensity)):p.isMeshToonMaterial?(s(m,p),f(m,p)):p.isMeshPhongMaterial?(s(m,p),u(m,p),p.envMap&&(m.envMapIntensity.value=p.envMapIntensity)):p.isMeshStandardMaterial?(s(m,p),d(m,p),p.isMeshPhysicalMaterial&&h(m,p,S)):p.isMeshMatcapMaterial?(s(m,p),g(m,p)):p.isMeshDepthMaterial?s(m,p):p.isMeshDistanceMaterial?(s(m,p),x(m,p)):p.isMeshNormalMaterial?s(m,p):p.isLineBasicMaterial?(o(m,p),p.isLineDashedMaterial&&a(m,p)):p.isPointsMaterial?c(m,p,b,w):p.isSpriteMaterial?l(m,p):p.isShadowMaterial?(m.color.value.copy(p.color),m.opacity.value=p.opacity):p.isShaderMaterial&&(p.uniformsNeedUpdate=!1)}function s(m,p){m.opacity.value=p.opacity,p.color&&m.diffuse.value.copy(p.color),p.emissive&&m.emissive.value.copy(p.emissive).multiplyScalar(p.emissiveIntensity),p.map&&(m.map.value=p.map,t(p.map,m.mapTransform)),p.alphaMap&&(m.alphaMap.value=p.alphaMap,t(p.alphaMap,m.alphaMapTransform)),p.bumpMap&&(m.bumpMap.value=p.bumpMap,t(p.bumpMap,m.bumpMapTransform),m.bumpScale.value=p.bumpScale,p.side===mn&&(m.bumpScale.value*=-1)),p.normalMap&&(m.normalMap.value=p.normalMap,t(p.normalMap,m.normalMapTransform),m.normalScale.value.copy(p.normalScale),p.side===mn&&m.normalScale.value.negate()),p.displacementMap&&(m.displacementMap.value=p.displacementMap,t(p.displacementMap,m.displacementMapTransform),m.displacementScale.value=p.displacementScale,m.displacementBias.value=p.displacementBias),p.emissiveMap&&(m.emissiveMap.value=p.emissiveMap,t(p.emissiveMap,m.emissiveMapTransform)),p.specularMap&&(m.specularMap.value=p.specularMap,t(p.specularMap,m.specularMapTransform)),p.alphaTest>0&&(m.alphaTest.value=p.alphaTest);let b=e.get(p),w=b.envMap,S=b.envMapRotation;w&&(m.envMap.value=w,m.envMapRotation.value.setFromMatrix4(F2.makeRotationFromEuler(S)).transpose(),w.isCubeTexture&&w.isRenderTargetTexture===!1&&m.envMapRotation.value.premultiply(DE),m.reflectivity.value=p.reflectivity,m.ior.value=p.ior,m.refractionRatio.value=p.refractionRatio),p.lightMap&&(m.lightMap.value=p.lightMap,m.lightMapIntensity.value=p.lightMapIntensity,t(p.lightMap,m.lightMapTransform)),p.aoMap&&(m.aoMap.value=p.aoMap,m.aoMapIntensity.value=p.aoMapIntensity,t(p.aoMap,m.aoMapTransform))}function o(m,p){m.diffuse.value.copy(p.color),m.opacity.value=p.opacity,p.map&&(m.map.value=p.map,t(p.map,m.mapTransform))}function a(m,p){m.dashSize.value=p.dashSize,m.totalSize.value=p.dashSize+p.gapSize,m.scale.value=p.scale}function c(m,p,b,w){m.diffuse.value.copy(p.color),m.opacity.value=p.opacity,m.size.value=p.size*b,m.scale.value=w*.5,p.map&&(m.map.value=p.map,t(p.map,m.uvTransform)),p.alphaMap&&(m.alphaMap.value=p.alphaMap,t(p.alphaMap,m.alphaMapTransform)),p.alphaTest>0&&(m.alphaTest.value=p.alphaTest)}function l(m,p){m.diffuse.value.copy(p.color),m.opacity.value=p.opacity,m.rotation.value=p.rotation,p.map&&(m.map.value=p.map,t(p.map,m.mapTransform)),p.alphaMap&&(m.alphaMap.value=p.alphaMap,t(p.alphaMap,m.alphaMapTransform)),p.alphaTest>0&&(m.alphaTest.value=p.alphaTest)}function u(m,p){m.specular.value.copy(p.specular),m.shininess.value=Math.max(p.shininess,1e-4)}function f(m,p){p.gradientMap&&(m.gradientMap.value=p.gradientMap)}function d(m,p){m.metalness.value=p.metalness,p.metalnessMap&&(m.metalnessMap.value=p.metalnessMap,t(p.metalnessMap,m.metalnessMapTransform)),m.roughness.value=p.roughness,p.roughnessMap&&(m.roughnessMap.value=p.roughnessMap,t(p.roughnessMap,m.roughnessMapTransform)),p.envMap&&(m.envMapIntensity.value=p.envMapIntensity)}function h(m,p,b){m.ior.value=p.ior,p.sheen>0&&(m.sheenColor.value.copy(p.sheenColor).multiplyScalar(p.sheen),m.sheenRoughness.value=p.sheenRoughness,p.sheenColorMap&&(m.sheenColorMap.value=p.sheenColorMap,t(p.sheenColorMap,m.sheenColorMapTransform)),p.sheenRoughnessMap&&(m.sheenRoughnessMap.value=p.sheenRoughnessMap,t(p.sheenRoughnessMap,m.sheenRoughnessMapTransform))),p.clearcoat>0&&(m.clearcoat.value=p.clearcoat,m.clearcoatRoughness.value=p.clearcoatRoughness,p.clearcoatMap&&(m.clearcoatMap.value=p.clearcoatMap,t(p.clearcoatMap,m.clearcoatMapTransform)),p.clearcoatRoughnessMap&&(m.clearcoatRoughnessMap.value=p.clearcoatRoughnessMap,t(p.clearcoatRoughnessMap,m.clearcoatRoughnessMapTransform)),p.clearcoatNormalMap&&(m.clearcoatNormalMap.value=p.clearcoatNormalMap,t(p.clearcoatNormalMap,m.clearcoatNormalMapTransform),m.clearcoatNormalScale.value.copy(p.clearcoatNormalScale),p.side===mn&&m.clearcoatNormalScale.value.negate())),p.dispersion>0&&(m.dispersion.value=p.dispersion),p.iridescence>0&&(m.iridescence.value=p.iridescence,m.iridescenceIOR.value=p.iridescenceIOR,m.iridescenceThicknessMinimum.value=p.iridescenceThicknessRange[0],m.iridescenceThicknessMaximum.value=p.iridescenceThicknessRange[1],p.iridescenceMap&&(m.iridescenceMap.value=p.iridescenceMap,t(p.iridescenceMap,m.iridescenceMapTransform)),p.iridescenceThicknessMap&&(m.iridescenceThicknessMap.value=p.iridescenceThicknessMap,t(p.iridescenceThicknessMap,m.iridescenceThicknessMapTransform))),p.transmission>0&&(m.transmission.value=p.transmission,m.transmissionSamplerMap.value=b.texture,m.transmissionSamplerSize.value.set(b.width,b.height),p.transmissionMap&&(m.transmissionMap.value=p.transmissionMap,t(p.transmissionMap,m.transmissionMapTransform)),m.thickness.value=p.thickness,p.thicknessMap&&(m.thicknessMap.value=p.thicknessMap,t(p.thicknessMap,m.thicknessMapTransform)),m.attenuationDistance.value=p.attenuationDistance,m.attenuationColor.value.copy(p.attenuationColor)),p.anisotropy>0&&(m.anisotropyVector.value.set(p.anisotropy*Math.cos(p.anisotropyRotation),p.anisotropy*Math.sin(p.anisotropyRotation)),p.anisotropyMap&&(m.anisotropyMap.value=p.anisotropyMap,t(p.anisotropyMap,m.anisotropyMapTransform))),m.specularIntensity.value=p.specularIntensity,m.specularColor.value.copy(p.specularColor),p.specularColorMap&&(m.specularColorMap.value=p.specularColorMap,t(p.specularColorMap,m.specularColorMapTransform)),p.specularIntensityMap&&(m.specularIntensityMap.value=p.specularIntensityMap,t(p.specularIntensityMap,m.specularIntensityMapTransform))}function g(m,p){p.matcap&&(m.matcap.value=p.matcap)}function x(m,p){let b=e.get(p).light;m.referencePosition.value.setFromMatrixPosition(b.matrixWorld),m.nearDistance.value=b.shadow.camera.near,m.farDistance.value=b.shadow.camera.far}return{refreshFogUniforms:i,refreshMaterialUniforms:r}}function k2(n,e,t,i){let r={},s={},o=[],a=n.getParameter(n.MAX_UNIFORM_BUFFER_BINDINGS);function c(b,w){let S=w.program;i.uniformBlockBinding(b,S)}function l(b,w){let S=r[b.id];S===void 0&&(g(b),S=u(b),r[b.id]=S,b.addEventListener("dispose",m));let D=w.program;i.updateUBOMapping(b,D);let E=e.render.frame;s[b.id]!==E&&(d(b),s[b.id]=E)}function u(b){let w=f();b.__bindingPointIndex=w;let S=n.createBuffer(),D=b.__size,E=b.usage;return n.bindBuffer(n.UNIFORM_BUFFER,S),n.bufferData(n.UNIFORM_BUFFER,D,E),n.bindBuffer(n.UNIFORM_BUFFER,null),n.bindBufferBase(n.UNIFORM_BUFFER,w,S),S}function f(){for(let b=0;b<a;b++)if(o.indexOf(b)===-1)return o.push(b),b;return Le("WebGLRenderer: Maximum number of simultaneously usable uniforms groups reached."),0}function d(b){let w=r[b.id],S=b.uniforms,D=b.__cache;n.bindBuffer(n.UNIFORM_BUFFER,w);for(let E=0,A=S.length;E<A;E++){let y=Array.isArray(S[E])?S[E]:[S[E]];for(let C=0,P=y.length;C<P;C++){let T=y[C];if(h(T,E,C,D)===!0){let F=T.__offset,G=Array.isArray(T.value)?T.value:[T.value],W=0;for(let N=0;N<G.length;N++){let H=G[N],U=x(H);typeof H=="number"||typeof H=="boolean"?(T.__data[0]=H,n.bufferSubData(n.UNIFORM_BUFFER,F+W,T.__data)):H.isMatrix3?(T.__data[0]=H.elements[0],T.__data[1]=H.elements[1],T.__data[2]=H.elements[2],T.__data[3]=0,T.__data[4]=H.elements[3],T.__data[5]=H.elements[4],T.__data[6]=H.elements[5],T.__data[7]=0,T.__data[8]=H.elements[6],T.__data[9]=H.elements[7],T.__data[10]=H.elements[8],T.__data[11]=0):ArrayBuffer.isView(H)?T.__data.set(new H.constructor(H.buffer,H.byteOffset,T.__data.length)):(H.toArray(T.__data,W),W+=U.storage/Float32Array.BYTES_PER_ELEMENT)}n.bufferSubData(n.UNIFORM_BUFFER,F,T.__data)}}}n.bindBuffer(n.UNIFORM_BUFFER,null)}function h(b,w,S,D){let E=b.value,A=w+"_"+S;if(D[A]===void 0)return typeof E=="number"||typeof E=="boolean"?D[A]=E:ArrayBuffer.isView(E)?D[A]=E.slice():D[A]=E.clone(),!0;{let y=D[A];if(typeof E=="number"||typeof E=="boolean"){if(y!==E)return D[A]=E,!0}else{if(ArrayBuffer.isView(E))return!0;if(y.equals(E)===!1)return y.copy(E),!0}}return!1}function g(b){let w=b.uniforms,S=0,D=16;for(let A=0,y=w.length;A<y;A++){let C=Array.isArray(w[A])?w[A]:[w[A]];for(let P=0,T=C.length;P<T;P++){let F=C[P],G=Array.isArray(F.value)?F.value:[F.value];for(let W=0,N=G.length;W<N;W++){let H=G[W],U=x(H),ee=S%D,te=ee%U.boundary,he=ee+te;S+=te,he!==0&&D-he<U.storage&&(S+=D-he),F.__data=new Float32Array(U.storage/Float32Array.BYTES_PER_ELEMENT),F.__offset=S,S+=U.storage}}}let E=S%D;return E>0&&(S+=D-E),b.__size=S,b.__cache={},this}function x(b){let w={boundary:0,storage:0};return typeof b=="number"||typeof b=="boolean"?(w.boundary=4,w.storage=4):b.isVector2?(w.boundary=8,w.storage=8):b.isVector3||b.isColor?(w.boundary=16,w.storage=12):b.isVector4?(w.boundary=16,w.storage=16):b.isMatrix3?(w.boundary=48,w.storage=48):b.isMatrix4?(w.boundary=64,w.storage=64):b.isTexture?Oe("WebGLRenderer: Texture samplers can not be part of an uniforms group."):ArrayBuffer.isView(b)?(w.boundary=16,w.storage=b.byteLength):Oe("WebGLRenderer: Unsupported uniform value type.",b),w}function m(b){let w=b.target;w.removeEventListener("dispose",m);let S=o.indexOf(w.__bindingPointIndex);o.splice(S,1),n.deleteBuffer(r[w.id]),delete r[w.id],delete s[w.id]}function p(){for(let b in r)n.deleteBuffer(r[b]);o=[],r={},s={}}return{bind:c,update:l,dispose:p}}var U2=new Uint16Array([12469,15057,12620,14925,13266,14620,13807,14376,14323,13990,14545,13625,14713,13328,14840,12882,14931,12528,14996,12233,15039,11829,15066,11525,15080,11295,15085,10976,15082,10705,15073,10495,13880,14564,13898,14542,13977,14430,14158,14124,14393,13732,14556,13410,14702,12996,14814,12596,14891,12291,14937,11834,14957,11489,14958,11194,14943,10803,14921,10506,14893,10278,14858,9960,14484,14039,14487,14025,14499,13941,14524,13740,14574,13468,14654,13106,14743,12678,14818,12344,14867,11893,14889,11509,14893,11180,14881,10751,14852,10428,14812,10128,14765,9754,14712,9466,14764,13480,14764,13475,14766,13440,14766,13347,14769,13070,14786,12713,14816,12387,14844,11957,14860,11549,14868,11215,14855,10751,14825,10403,14782,10044,14729,9651,14666,9352,14599,9029,14967,12835,14966,12831,14963,12804,14954,12723,14936,12564,14917,12347,14900,11958,14886,11569,14878,11247,14859,10765,14828,10401,14784,10011,14727,9600,14660,9289,14586,8893,14508,8533,15111,12234,15110,12234,15104,12216,15092,12156,15067,12010,15028,11776,14981,11500,14942,11205,14902,10752,14861,10393,14812,9991,14752,9570,14682,9252,14603,8808,14519,8445,14431,8145,15209,11449,15208,11451,15202,11451,15190,11438,15163,11384,15117,11274,15055,10979,14994,10648,14932,10343,14871,9936,14803,9532,14729,9218,14645,8742,14556,8381,14461,8020,14365,7603,15273,10603,15272,10607,15267,10619,15256,10631,15231,10614,15182,10535,15118,10389,15042,10167,14963,9787,14883,9447,14800,9115,14710,8665,14615,8318,14514,7911,14411,7507,14279,7198,15314,9675,15313,9683,15309,9712,15298,9759,15277,9797,15229,9773,15166,9668,15084,9487,14995,9274,14898,8910,14800,8539,14697,8234,14590,7790,14479,7409,14367,7067,14178,6621,15337,8619,15337,8631,15333,8677,15325,8769,15305,8871,15264,8940,15202,8909,15119,8775,15022,8565,14916,8328,14804,8009,14688,7614,14569,7287,14448,6888,14321,6483,14088,6171,15350,7402,15350,7419,15347,7480,15340,7613,15322,7804,15287,7973,15229,8057,15148,8012,15046,7846,14933,7611,14810,7357,14682,7069,14552,6656,14421,6316,14251,5948,14007,5528,15356,5942,15356,5977,15353,6119,15348,6294,15332,6551,15302,6824,15249,7044,15171,7122,15070,7050,14949,6861,14818,6611,14679,6349,14538,6067,14398,5651,14189,5311,13935,4958,15359,4123,15359,4153,15356,4296,15353,4646,15338,5160,15311,5508,15263,5829,15188,6042,15088,6094,14966,6001,14826,5796,14678,5543,14527,5287,14377,4985,14133,4586,13869,4257,15360,1563,15360,1642,15358,2076,15354,2636,15341,3350,15317,4019,15273,4429,15203,4732,15105,4911,14981,4932,14836,4818,14679,4621,14517,4386,14359,4156,14083,3795,13808,3437,15360,122,15360,137,15358,285,15355,636,15344,1274,15322,2177,15281,2765,15215,3223,15120,3451,14995,3569,14846,3567,14681,3466,14511,3305,14344,3121,14037,2800,13753,2467,15360,0,15360,1,15359,21,15355,89,15346,253,15325,479,15287,796,15225,1148,15133,1492,15008,1749,14856,1882,14685,1886,14506,1783,14324,1608,13996,1398,13702,1183]),$i=null;function B2(){return $i===null&&($i=new sf(U2,16,16,rs,Wi),$i.name="DFG_LUT",$i.minFilter=pn,$i.magFilter=pn,$i.wrapS=Bi,$i.wrapT=Bi,$i.generateMipmaps=!1,$i.needsUpdate=!0),$i}var ph=class{constructor(e={}){let{canvas:t=XS(),context:i=null,depth:r=!0,stencil:s=!1,alpha:o=!1,antialias:a=!1,premultipliedAlpha:c=!0,preserveDrawingBuffer:l=!1,powerPreference:u="default",failIfMajorPerformanceCaveat:f=!1,reversedDepthBuffer:d=!1,outputBufferType:h=kn}=e;this.isWebGLRenderer=!0;let g;if(i!==null){if(typeof WebGLRenderingContext<"u"&&i instanceof WebGLRenderingContext)throw new Error("THREE.WebGLRenderer: WebGL 1 is not supported since r163.");g=i.getContextAttributes().alpha}else g=o;let x=h,m=new Set([If,Af,Df]),p=new Set([kn,Ei,ma,ga,Cf,Tf]),b=new Uint32Array(4),w=new Int32Array(4),S=new k,D=null,E=null,A=[],y=[],C=null;this.domElement=t,this.debug={checkShaderErrors:!0,onShaderError:null},this.autoClear=!0,this.autoClearColor=!0,this.autoClearDepth=!0,this.autoClearStencil=!0,this.sortObjects=!0,this.clippingPlanes=[],this.localClippingEnabled=!1,this.toneMapping=Si,this.toneMappingExposure=1,this.transmissionResolutionScale=1;let P=this,T=!1,F=null;this._outputColorSpace=$n;let G=0,W=0,N=null,H=-1,U=null,ee=new kt,te=new kt,he=null,Se=new ct(0),De=0,pt=t.width,Mt=t.height,$e=1,J=null,ve=null,se=new kt(0,0,pt,Mt),Fe=new kt(0,0,pt,Mt),Ve=!1,ke=new aa,Ot=!1,it=!1,bt=new Lt,Pt=new k,et=new kt,Jt={background:null,fog:null,environment:null,overrideMaterial:null,isScene:!0},Ft=!1;function Un(){return N===null?$e:1}let R=i;function Kt(_,O){return t.getContext(_,O)}try{let _={alpha:!0,depth:r,stencil:s,antialias:a,premultipliedAlpha:c,preserveDrawingBuffer:l,powerPreference:u,failIfMajorPerformanceCaveat:f};if("setAttribute"in t&&t.setAttribute("data-engine",`three.js r${Mf}`),t.addEventListener("webglcontextlost",K,!1),t.addEventListener("webglcontextrestored",we,!1),t.addEventListener("webglcontextcreationerror",je,!1),R===null){let O="webgl2";if(R=Kt(O,_),R===null)throw Kt(O)?new Error("Error creating WebGL context with your selected attributes."):new Error("Error creating WebGL context.")}}catch(_){throw Le("WebGLRenderer: "+_.message),_}let rt,It,ue,Ut,M,v,L,X,Q,ne,ce,j,Z,ye,Me,oe,ie,Ue,qe,vt,I,re,$;function _e(){rt=new $F(R),rt.init(),I=new N2(R,rt),It=new UF(R,rt,e,I),ue=new I2(R,rt),It.reversedDepthBuffer&&d&&ue.buffers.depth.setReversed(!0),Ut=new YF(R),M=new g2,v=new R2(R,rt,ue,M,It,I,Ut),L=new WF(P),X=new QN(R),re=new LF(R,X),Q=new qF(R,X,Ut,re),ne=new JF(R,Q,X,re,Ut),Ue=new ZF(R,It,v),Me=new BF(M),ce=new m2(P,L,rt,It,re,Me),j=new L2(P,M),Z=new y2,ye=new E2(rt),ie=new FF(P,L,ue,ne,g,c),oe=new A2(P,ne,It),$=new k2(R,Ut,It,ue),qe=new kF(R,rt,Ut),vt=new XF(R,rt,Ut),Ut.programs=ce.programs,P.capabilities=It,P.extensions=rt,P.properties=M,P.renderLists=Z,P.shadowMap=oe,P.state=ue,P.info=Ut}_e(),x!==kn&&(C=new QF(x,t.width,t.height,r,s));let ae=new Ty(P,R);this.xr=ae,this.getContext=function(){return R},this.getContextAttributes=function(){return R.getContextAttributes()},this.forceContextLoss=function(){let _=rt.get("WEBGL_lose_context");_&&_.loseContext()},this.forceContextRestore=function(){let _=rt.get("WEBGL_lose_context");_&&_.restoreContext()},this.getPixelRatio=function(){return $e},this.setPixelRatio=function(_){_!==void 0&&($e=_,this.setSize(pt,Mt,!1))},this.getSize=function(_){return _.set(pt,Mt)},this.setSize=function(_,O,z=!0){if(ae.isPresenting){Oe("WebGLRenderer: Can't change size while VR device is presenting.");return}pt=_,Mt=O,t.width=Math.floor(_*$e),t.height=Math.floor(O*$e),z===!0&&(t.style.width=_+"px",t.style.height=O+"px"),C!==null&&C.setSize(t.width,t.height),this.setViewport(0,0,_,O)},this.getDrawingBufferSize=function(_){return _.set(pt*$e,Mt*$e).floor()},this.setDrawingBufferSize=function(_,O,z){pt=_,Mt=O,$e=z,t.width=Math.floor(_*z),t.height=Math.floor(O*z),this.setViewport(0,0,_,O)},this.setEffects=function(_){if(x===kn){Le("THREE.WebGLRenderer: setEffects() requires outputBufferType set to HalfFloatType or FloatType.");return}if(_){for(let O=0;O<_.length;O++)if(_[O].isOutputPass===!0){Oe("THREE.WebGLRenderer: OutputPass is not needed in setEffects(). Tone mapping and color space conversion are applied automatically.");break}}C.setEffects(_||[])},this.getCurrentViewport=function(_){return _.copy(ee)},this.getViewport=function(_){return _.copy(se)},this.setViewport=function(_,O,z,B){_.isVector4?se.set(_.x,_.y,_.z,_.w):se.set(_,O,z,B),ue.viewport(ee.copy(se).multiplyScalar($e).round())},this.getScissor=function(_){return _.copy(Fe)},this.setScissor=function(_,O,z,B){_.isVector4?Fe.set(_.x,_.y,_.z,_.w):Fe.set(_,O,z,B),ue.scissor(te.copy(Fe).multiplyScalar($e).round())},this.getScissorTest=function(){return Ve},this.setScissorTest=function(_){ue.setScissorTest(Ve=_)},this.setOpaqueSort=function(_){J=_},this.setTransparentSort=function(_){ve=_},this.getClearColor=function(_){return _.copy(ie.getClearColor())},this.setClearColor=function(){ie.setClearColor(...arguments)},this.getClearAlpha=function(){return ie.getClearAlpha()},this.setClearAlpha=function(){ie.setClearAlpha(...arguments)},this.clear=function(_=!0,O=!0,z=!0){let B=0;if(_){let V=!1;if(N!==null){let me=N.texture.format;V=m.has(me)}if(V){let me=N.texture.type,be=p.has(me),pe=ie.getClearColor(),Ee=ie.getClearAlpha(),Te=pe.r,We=pe.g,Ke=pe.b;be?(b[0]=Te,b[1]=We,b[2]=Ke,b[3]=Ee,R.clearBufferuiv(R.COLOR,0,b)):(w[0]=Te,w[1]=We,w[2]=Ke,w[3]=Ee,R.clearBufferiv(R.COLOR,0,w))}else B|=R.COLOR_BUFFER_BIT}O&&(B|=R.DEPTH_BUFFER_BIT,this.state.buffers.depth.setMask(!0)),z&&(B|=R.STENCIL_BUFFER_BIT,this.state.buffers.stencil.setMask(4294967295)),B!==0&&R.clear(B)},this.clearColor=function(){this.clear(!0,!1,!1)},this.clearDepth=function(){this.clear(!1,!0,!1)},this.clearStencil=function(){this.clear(!1,!1,!0)},this.setNodesHandler=function(_){_.setRenderer(this),F=_},this.dispose=function(){t.removeEventListener("webglcontextlost",K,!1),t.removeEventListener("webglcontextrestored",we,!1),t.removeEventListener("webglcontextcreationerror",je,!1),ie.dispose(),Z.dispose(),ye.dispose(),M.dispose(),L.dispose(),ne.dispose(),re.dispose(),$.dispose(),ce.dispose(),ae.dispose(),ae.removeEventListener("sessionstart",By),ae.removeEventListener("sessionend",Vy),as.stop()};function K(_){_.preventDefault(),cy("WebGLRenderer: Context Lost."),T=!0}function we(){cy("WebGLRenderer: Context Restored."),T=!1;let _=Ut.autoReset,O=oe.enabled,z=oe.autoUpdate,B=oe.needsUpdate,V=oe.type;_e(),Ut.autoReset=_,oe.enabled=O,oe.autoUpdate=z,oe.needsUpdate=B,oe.type=V}function je(_){Le("WebGLRenderer: A WebGL context could not be created. Reason: ",_.statusMessage)}function zt(_){let O=_.target;O.removeEventListener("dispose",zt),St(O)}function St(_){Xi(_),M.remove(_)}function Xi(_){let O=M.get(_).programs;O!==void 0&&(O.forEach(function(z){ce.releaseProgram(z)}),_.isShaderMaterial&&ce.releaseShaderCache(_))}this.renderBufferDirect=function(_,O,z,B,V,me){O===null&&(O=Jt);let be=V.isMesh&&V.matrixWorld.determinant()<0,pe=iw(_,O,z,B,V);ue.setMaterial(B,be);let Ee=z.index,Te=1;if(B.wireframe===!0){if(Ee=Q.getWireframeAttribute(z),Ee===void 0)return;Te=2}let We=z.drawRange,Ke=z.attributes.position,Ae=We.start*Te,Et=(We.start+We.count)*Te;me!==null&&(Ae=Math.max(Ae,me.start*Te),Et=Math.min(Et,(me.start+me.count)*Te)),Ee!==null?(Ae=Math.max(Ae,0),Et=Math.min(Et,Ee.count)):Ke!=null&&(Ae=Math.max(Ae,0),Et=Math.min(Et,Ke.count));let Gt=Et-Ae;if(Gt<0||Gt===1/0)return;re.setup(V,B,pe,z,Ee);let Bt,Ct=qe;if(Ee!==null&&(Bt=X.get(Ee),Ct=vt,Ct.setIndex(Bt)),V.isMesh)B.wireframe===!0?(ue.setLineWidth(B.wireframeLinewidth*Un()),Ct.setMode(R.LINES)):Ct.setMode(R.TRIANGLES);else if(V.isLine){let gn=B.linewidth;gn===void 0&&(gn=1),ue.setLineWidth(gn*Un()),V.isLineSegments?Ct.setMode(R.LINES):V.isLineLoop?Ct.setMode(R.LINE_LOOP):Ct.setMode(R.LINE_STRIP)}else V.isPoints?Ct.setMode(R.POINTS):V.isSprite&&Ct.setMode(R.TRIANGLES);if(V.isBatchedMesh)if(rt.get("WEBGL_multi_draw"))Ct.renderMultiDraw(V._multiDrawStarts,V._multiDrawCounts,V._multiDrawCount);else{let gn=V._multiDrawStarts,xe=V._multiDrawCounts,Bn=V._multiDrawCount,mt=Ee?X.get(Ee).bytesPerElement:1,Zn=M.get(B).currentProgram.getUniforms();for(let Ti=0;Ti<Bn;Ti++)Zn.setValue(R,"_gl_DrawID",Ti),Ct.render(gn[Ti]/mt,xe[Ti])}else if(V.isInstancedMesh)Ct.renderInstances(Ae,Gt,V.count);else if(z.isInstancedBufferGeometry){let gn=z._maxInstanceCount!==void 0?z._maxInstanceCount:1/0,xe=Math.min(z.instanceCount,gn);Ct.renderInstances(Ae,Gt,xe)}else Ct.render(Ae,Gt)};function Ci(_,O,z){_.transparent===!0&&_.side===Gi&&_.forceSinglePass===!1?(_.side=mn,_.needsUpdate=!0,pl(_,O,z),_.side=xr,_.needsUpdate=!0,pl(_,O,z),_.side=Gi):pl(_,O,z)}this.compile=function(_,O,z=null){z===null&&(z=_),E=ye.get(z),E.init(O),y.push(E),z.traverseVisible(function(V){V.isLight&&V.layers.test(O.layers)&&(E.pushLight(V),V.castShadow&&E.pushShadow(V))}),_!==z&&_.traverseVisible(function(V){V.isLight&&V.layers.test(O.layers)&&(E.pushLight(V),V.castShadow&&E.pushShadow(V))}),E.setupLights();let B=new Set;return _.traverse(function(V){if(!(V.isMesh||V.isPoints||V.isLine||V.isSprite))return;let me=V.material;if(me)if(Array.isArray(me))for(let be=0;be<me.length;be++){let pe=me[be];Ci(pe,z,V),B.add(pe)}else Ci(me,z,V),B.add(me)}),E=y.pop(),B},this.compileAsync=function(_,O,z=null){let B=this.compile(_,O,z);return new Promise(V=>{function me(){if(B.forEach(function(be){M.get(be).currentProgram.isReady()&&B.delete(be)}),B.size===0){V(_);return}setTimeout(me,10)}rt.get("KHR_parallel_shader_compile")!==null?me():setTimeout(me,10)})};let Ph=null;function tw(_){Ph&&Ph(_)}function By(){as.stop()}function Vy(){as.start()}let as=new bE;as.setAnimationLoop(tw),typeof self<"u"&&as.setContext(self),this.setAnimationLoop=function(_){Ph=_,ae.setAnimationLoop(_),_===null?as.stop():as.start()},ae.addEventListener("sessionstart",By),ae.addEventListener("sessionend",Vy),this.render=function(_,O){if(O!==void 0&&O.isCamera!==!0){Le("WebGLRenderer.render: camera is not an instance of THREE.Camera.");return}if(T===!0)return;F!==null&&F.renderStart(_,O);let z=ae.enabled===!0&&ae.isPresenting===!0,B=C!==null&&(N===null||z)&&C.begin(P,N);if(_.matrixWorldAutoUpdate===!0&&_.updateMatrixWorld(),O.parent===null&&O.matrixWorldAutoUpdate===!0&&O.updateMatrixWorld(),ae.enabled===!0&&ae.isPresenting===!0&&(C===null||C.isCompositing()===!1)&&(ae.cameraAutoUpdate===!0&&ae.updateCamera(O),O=ae.getCamera()),_.isScene===!0&&_.onBeforeRender(P,_,O,N),E=ye.get(_,y.length),E.init(O),E.state.textureUnits=v.getTextureUnits(),y.push(E),bt.multiplyMatrices(O.projectionMatrix,O.matrixWorldInverse),ke.setFromProjectionMatrix(bt,Mi,O.reversedDepth),it=this.localClippingEnabled,Ot=Me.init(this.clippingPlanes,it),D=Z.get(_,A.length),D.init(),A.push(D),ae.enabled===!0&&ae.isPresenting===!0){let be=P.xr.getDepthSensingMesh();be!==null&&Oh(be,O,-1/0,P.sortObjects)}Oh(_,O,0,P.sortObjects),D.finish(),P.sortObjects===!0&&D.sort(J,ve),Ft=ae.enabled===!1||ae.isPresenting===!1||ae.hasDepthSensing()===!1,Ft&&ie.addToRenderList(D,_),this.info.render.frame++,Ot===!0&&Me.beginShadows();let V=E.state.shadowsArray;if(oe.render(V,_,O),Ot===!0&&Me.endShadows(),this.info.autoReset===!0&&this.info.reset(),(B&&C.hasRenderPass())===!1){let be=D.opaque,pe=D.transmissive;if(E.setupLights(),O.isArrayCamera){let Ee=O.cameras;if(pe.length>0)for(let Te=0,We=Ee.length;Te<We;Te++){let Ke=Ee[Te];zy(be,pe,_,Ke)}Ft&&ie.render(_);for(let Te=0,We=Ee.length;Te<We;Te++){let Ke=Ee[Te];Hy(D,_,Ke,Ke.viewport)}}else pe.length>0&&zy(be,pe,_,O),Ft&&ie.render(_),Hy(D,_,O)}N!==null&&W===0&&(v.updateMultisampleRenderTarget(N),v.updateRenderTargetMipmap(N)),B&&C.end(P),_.isScene===!0&&_.onAfterRender(P,_,O),re.resetDefaultState(),H=-1,U=null,y.pop(),y.length>0?(E=y[y.length-1],v.setTextureUnits(E.state.textureUnits),Ot===!0&&Me.setGlobalState(P.clippingPlanes,E.state.camera)):E=null,A.pop(),A.length>0?D=A[A.length-1]:D=null,F!==null&&F.renderEnd()};function Oh(_,O,z,B){if(_.visible===!1)return;if(_.layers.test(O.layers)){if(_.isGroup)z=_.renderOrder;else if(_.isLOD)_.autoUpdate===!0&&_.update(O);else if(_.isLightProbeGrid)E.pushLightProbeGrid(_);else if(_.isLight)E.pushLight(_),_.castShadow&&E.pushShadow(_);else if(_.isSprite){if(!_.frustumCulled||ke.intersectsSprite(_)){B&&et.setFromMatrixPosition(_.matrixWorld).applyMatrix4(bt);let be=ne.update(_),pe=_.material;pe.visible&&D.push(_,be,pe,z,et.z,null)}}else if((_.isMesh||_.isLine||_.isPoints)&&(!_.frustumCulled||ke.intersectsObject(_))){let be=ne.update(_),pe=_.material;if(B&&(_.boundingSphere!==void 0?(_.boundingSphere===null&&_.computeBoundingSphere(),et.copy(_.boundingSphere.center)):(be.boundingSphere===null&&be.computeBoundingSphere(),et.copy(be.boundingSphere.center)),et.applyMatrix4(_.matrixWorld).applyMatrix4(bt)),Array.isArray(pe)){let Ee=be.groups;for(let Te=0,We=Ee.length;Te<We;Te++){let Ke=Ee[Te],Ae=pe[Ke.materialIndex];Ae&&Ae.visible&&D.push(_,be,Ae,z,et.z,Ke)}}else pe.visible&&D.push(_,be,pe,z,et.z,null)}}let me=_.children;for(let be=0,pe=me.length;be<pe;be++)Oh(me[be],O,z,B)}function Hy(_,O,z,B){let{opaque:V,transmissive:me,transparent:be}=_;E.setupLightsView(z),Ot===!0&&Me.setGlobalState(P.clippingPlanes,z),B&&ue.viewport(ee.copy(B)),V.length>0&&hl(V,O,z),me.length>0&&hl(me,O,z),be.length>0&&hl(be,O,z),ue.buffers.depth.setTest(!0),ue.buffers.depth.setMask(!0),ue.buffers.color.setMask(!0),ue.setPolygonOffset(!1)}function zy(_,O,z,B){if((z.isScene===!0?z.overrideMaterial:null)!==null)return;if(E.state.transmissionRenderTarget[B.id]===void 0){let Ae=rt.has("EXT_color_buffer_half_float")||rt.has("EXT_color_buffer_float");E.state.transmissionRenderTarget[B.id]=new qn(1,1,{generateMipmaps:!0,type:Ae?Wi:kn,minFilter:ns,samples:Math.max(4,It.samples),stencilBuffer:s,resolveDepthBuffer:!1,resolveStencilBuffer:!1,colorSpace:at.workingColorSpace})}let me=E.state.transmissionRenderTarget[B.id],be=B.viewport||ee;me.setSize(be.z*P.transmissionResolutionScale,be.w*P.transmissionResolutionScale);let pe=P.getRenderTarget(),Ee=P.getActiveCubeFace(),Te=P.getActiveMipmapLevel();P.setRenderTarget(me),P.getClearColor(Se),De=P.getClearAlpha(),De<1&&P.setClearColor(16777215,.5),P.clear(),Ft&&ie.render(z);let We=P.toneMapping;P.toneMapping=Si;let Ke=B.viewport;if(B.viewport!==void 0&&(B.viewport=void 0),E.setupLightsView(B),Ot===!0&&Me.setGlobalState(P.clippingPlanes,B),hl(_,z,B),v.updateMultisampleRenderTarget(me),v.updateRenderTargetMipmap(me),rt.has("WEBGL_multisampled_render_to_texture")===!1){let Ae=!1;for(let Et=0,Gt=O.length;Et<Gt;Et++){let Bt=O[Et],{object:Ct,geometry:gn,material:xe,group:Bn}=Bt;if(xe.side===Gi&&Ct.layers.test(B.layers)){let mt=xe.side;xe.side=mn,xe.needsUpdate=!0,Gy(Ct,z,B,gn,xe,Bn),xe.side=mt,xe.needsUpdate=!0,Ae=!0}}Ae===!0&&(v.updateMultisampleRenderTarget(me),v.updateRenderTargetMipmap(me))}P.setRenderTarget(pe,Ee,Te),P.setClearColor(Se,De),Ke!==void 0&&(B.viewport=Ke),P.toneMapping=We}function hl(_,O,z){let B=O.isScene===!0?O.overrideMaterial:null;for(let V=0,me=_.length;V<me;V++){let be=_[V],{object:pe,geometry:Ee,group:Te}=be,We=be.material;We.allowOverride===!0&&B!==null&&(We=B),pe.layers.test(z.layers)&&Gy(pe,O,z,Ee,We,Te)}}function Gy(_,O,z,B,V,me){_.onBeforeRender(P,O,z,B,V,me),_.modelViewMatrix.multiplyMatrices(z.matrixWorldInverse,_.matrixWorld),_.normalMatrix.getNormalMatrix(_.modelViewMatrix),V.onBeforeRender(P,O,z,B,_,me),V.transparent===!0&&V.side===Gi&&V.forceSinglePass===!1?(V.side=mn,V.needsUpdate=!0,P.renderBufferDirect(z,O,B,V,_,me),V.side=xr,V.needsUpdate=!0,P.renderBufferDirect(z,O,B,V,_,me),V.side=Gi):P.renderBufferDirect(z,O,B,V,_,me),_.onAfterRender(P,O,z,B,V,me)}function pl(_,O,z){O.isScene!==!0&&(O=Jt);let B=M.get(_),V=E.state.lights,me=E.state.shadowsArray,be=V.state.version,pe=ce.getParameters(_,V.state,me,O,z,E.state.lightProbeGridArray),Ee=ce.getProgramCacheKey(pe),Te=B.programs;B.environment=_.isMeshStandardMaterial||_.isMeshLambertMaterial||_.isMeshPhongMaterial?O.environment:null,B.fog=O.fog;let We=_.isMeshStandardMaterial||_.isMeshLambertMaterial&&!_.envMap||_.isMeshPhongMaterial&&!_.envMap;B.envMap=L.get(_.envMap||B.environment,We),B.envMapRotation=B.environment!==null&&_.envMap===null?O.environmentRotation:_.envMapRotation,Te===void 0&&(_.addEventListener("dispose",zt),Te=new Map,B.programs=Te);let Ke=Te.get(Ee);if(Ke!==void 0){if(B.currentProgram===Ke&&B.lightsStateVersion===be)return Wy(_,pe),Ke}else pe.uniforms=ce.getUniforms(_),F!==null&&_.isNodeMaterial&&F.build(_,z,pe),_.onBeforeCompile(pe,P),Ke=ce.acquireProgram(pe,Ee),Te.set(Ee,Ke),B.uniforms=pe.uniforms;let Ae=B.uniforms;return(!_.isShaderMaterial&&!_.isRawShaderMaterial||_.clipping===!0)&&(Ae.clippingPlanes=Me.uniform),Wy(_,pe),B.needsLights=sw(_),B.lightsStateVersion=be,B.needsLights&&(Ae.ambientLightColor.value=V.state.ambient,Ae.lightProbe.value=V.state.probe,Ae.directionalLights.value=V.state.directional,Ae.directionalLightShadows.value=V.state.directionalShadow,Ae.spotLights.value=V.state.spot,Ae.spotLightShadows.value=V.state.spotShadow,Ae.rectAreaLights.value=V.state.rectArea,Ae.ltc_1.value=V.state.rectAreaLTC1,Ae.ltc_2.value=V.state.rectAreaLTC2,Ae.pointLights.value=V.state.point,Ae.pointLightShadows.value=V.state.pointShadow,Ae.hemisphereLights.value=V.state.hemi,Ae.directionalShadowMatrix.value=V.state.directionalShadowMatrix,Ae.spotLightMatrix.value=V.state.spotLightMatrix,Ae.spotLightMap.value=V.state.spotLightMap,Ae.pointShadowMatrix.value=V.state.pointShadowMatrix),B.lightProbeGrid=E.state.lightProbeGridArray.length>0,B.currentProgram=Ke,B.uniformsList=null,Ke}function jy(_){if(_.uniformsList===null){let O=_.currentProgram.getUniforms();_.uniformsList=ya.seqWithValue(O.seq,_.uniforms)}return _.uniformsList}function Wy(_,O){let z=M.get(_);z.outputColorSpace=O.outputColorSpace,z.batching=O.batching,z.batchingColor=O.batchingColor,z.instancing=O.instancing,z.instancingColor=O.instancingColor,z.instancingMorph=O.instancingMorph,z.skinning=O.skinning,z.morphTargets=O.morphTargets,z.morphNormals=O.morphNormals,z.morphColors=O.morphColors,z.morphTargetsCount=O.morphTargetsCount,z.numClippingPlanes=O.numClippingPlanes,z.numIntersection=O.numClipIntersection,z.vertexAlphas=O.vertexAlphas,z.vertexTangents=O.vertexTangents,z.toneMapping=O.toneMapping}function nw(_,O){if(_.length===0)return null;if(_.length===1)return _[0].texture!==null?_[0]:null;S.setFromMatrixPosition(O.matrixWorld);for(let z=0,B=_.length;z<B;z++){let V=_[z];if(V.texture!==null&&V.boundingBox.containsPoint(S))return V}return null}function iw(_,O,z,B,V){O.isScene!==!0&&(O=Jt),v.resetTextureUnits();let me=O.fog,be=B.isMeshStandardMaterial||B.isMeshLambertMaterial||B.isMeshPhongMaterial?O.environment:null,pe=N===null?P.outputColorSpace:N.isXRRenderTarget===!0?N.texture.colorSpace:at.workingColorSpace,Ee=B.isMeshStandardMaterial||B.isMeshLambertMaterial&&!B.envMap||B.isMeshPhongMaterial&&!B.envMap,Te=L.get(B.envMap||be,Ee),We=B.vertexColors===!0&&!!z.attributes.color&&z.attributes.color.itemSize===4,Ke=!!z.attributes.tangent&&(!!B.normalMap||B.anisotropy>0),Ae=!!z.morphAttributes.position,Et=!!z.morphAttributes.normal,Gt=!!z.morphAttributes.color,Bt=Si;B.toneMapped&&(N===null||N.isXRRenderTarget===!0)&&(Bt=P.toneMapping);let Ct=z.morphAttributes.position||z.morphAttributes.normal||z.morphAttributes.color,gn=Ct!==void 0?Ct.length:0,xe=M.get(B),Bn=E.state.lights;if(Ot===!0&&(it===!0||_!==U)){let Rt=_===U&&B.id===H;Me.setState(B,_,Rt)}let mt=!1;B.version===xe.__version?(xe.needsLights&&xe.lightsStateVersion!==Bn.state.version||xe.outputColorSpace!==pe||V.isBatchedMesh&&xe.batching===!1||!V.isBatchedMesh&&xe.batching===!0||V.isBatchedMesh&&xe.batchingColor===!0&&V.colorTexture===null||V.isBatchedMesh&&xe.batchingColor===!1&&V.colorTexture!==null||V.isInstancedMesh&&xe.instancing===!1||!V.isInstancedMesh&&xe.instancing===!0||V.isSkinnedMesh&&xe.skinning===!1||!V.isSkinnedMesh&&xe.skinning===!0||V.isInstancedMesh&&xe.instancingColor===!0&&V.instanceColor===null||V.isInstancedMesh&&xe.instancingColor===!1&&V.instanceColor!==null||V.isInstancedMesh&&xe.instancingMorph===!0&&V.morphTexture===null||V.isInstancedMesh&&xe.instancingMorph===!1&&V.morphTexture!==null||xe.envMap!==Te||B.fog===!0&&xe.fog!==me||xe.numClippingPlanes!==void 0&&(xe.numClippingPlanes!==Me.numPlanes||xe.numIntersection!==Me.numIntersection)||xe.vertexAlphas!==We||xe.vertexTangents!==Ke||xe.morphTargets!==Ae||xe.morphNormals!==Et||xe.morphColors!==Gt||xe.toneMapping!==Bt||xe.morphTargetsCount!==gn||!!xe.lightProbeGrid!=E.state.lightProbeGridArray.length>0)&&(mt=!0):(mt=!0,xe.__version=B.version);let Zn=xe.currentProgram;mt===!0&&(Zn=pl(B,O,V),F&&B.isNodeMaterial&&F.onUpdateProgram(B,Zn,xe));let Ti=!1,wr=!1,Ws=!1,Tt=Zn.getUniforms(),jt=xe.uniforms;if(ue.useProgram(Zn.program)&&(Ti=!0,wr=!0,Ws=!0),B.id!==H&&(H=B.id,wr=!0),xe.needsLights){let Rt=nw(E.state.lightProbeGridArray,V);xe.lightProbeGrid!==Rt&&(xe.lightProbeGrid=Rt,wr=!0)}if(Ti||U!==_){ue.buffers.depth.getReversed()&&_.reversedDepth!==!0&&(_._reversedDepth=!0,_.updateProjectionMatrix()),Tt.setValue(R,"projectionMatrix",_.projectionMatrix),Tt.setValue(R,"viewMatrix",_.matrixWorldInverse);let Tr=Tt.map.cameraPosition;Tr!==void 0&&Tr.setValue(R,Pt.setFromMatrixPosition(_.matrixWorld)),It.logarithmicDepthBuffer&&Tt.setValue(R,"logDepthBufFC",2/(Math.log(_.far+1)/Math.LN2)),(B.isMeshPhongMaterial||B.isMeshToonMaterial||B.isMeshLambertMaterial||B.isMeshBasicMaterial||B.isMeshStandardMaterial||B.isShaderMaterial)&&Tt.setValue(R,"isOrthographic",_.isOrthographicCamera===!0),U!==_&&(U=_,wr=!0,Ws=!0)}if(xe.needsLights&&(Bn.state.directionalShadowMap.length>0&&Tt.setValue(R,"directionalShadowMap",Bn.state.directionalShadowMap,v),Bn.state.spotShadowMap.length>0&&Tt.setValue(R,"spotShadowMap",Bn.state.spotShadowMap,v),Bn.state.pointShadowMap.length>0&&Tt.setValue(R,"pointShadowMap",Bn.state.pointShadowMap,v)),V.isSkinnedMesh){Tt.setOptional(R,V,"bindMatrix"),Tt.setOptional(R,V,"bindMatrixInverse");let Rt=V.skeleton;Rt&&(Rt.boneTexture===null&&Rt.computeBoneTexture(),Tt.setValue(R,"boneTexture",Rt.boneTexture,v))}V.isBatchedMesh&&(Tt.setOptional(R,V,"batchingTexture"),Tt.setValue(R,"batchingTexture",V._matricesTexture,v),Tt.setOptional(R,V,"batchingIdTexture"),Tt.setValue(R,"batchingIdTexture",V._indirectTexture,v),Tt.setOptional(R,V,"batchingColorTexture"),V._colorsTexture!==null&&Tt.setValue(R,"batchingColorTexture",V._colorsTexture,v));let Cr=z.morphAttributes;if((Cr.position!==void 0||Cr.normal!==void 0||Cr.color!==void 0)&&Ue.update(V,z,Zn),(wr||xe.receiveShadow!==V.receiveShadow)&&(xe.receiveShadow=V.receiveShadow,Tt.setValue(R,"receiveShadow",V.receiveShadow)),(B.isMeshStandardMaterial||B.isMeshLambertMaterial||B.isMeshPhongMaterial)&&B.envMap===null&&O.environment!==null&&(jt.envMapIntensity.value=O.environmentIntensity),jt.dfgLUT!==void 0&&(jt.dfgLUT.value=B2()),wr){if(Tt.setValue(R,"toneMappingExposure",P.toneMappingExposure),xe.needsLights&&rw(jt,Ws),me&&B.fog===!0&&j.refreshFogUniforms(jt,me),j.refreshMaterialUniforms(jt,B,$e,Mt,E.state.transmissionRenderTarget[_.id]),xe.needsLights&&xe.lightProbeGrid){let Rt=xe.lightProbeGrid;jt.probesSH.value=Rt.texture,jt.probesMin.value.copy(Rt.boundingBox.min),jt.probesMax.value.copy(Rt.boundingBox.max),jt.probesResolution.value.copy(Rt.resolution)}ya.upload(R,jy(xe),jt,v)}if(B.isShaderMaterial&&B.uniformsNeedUpdate===!0&&(ya.upload(R,jy(xe),jt,v),B.uniformsNeedUpdate=!1),B.isSpriteMaterial&&Tt.setValue(R,"center",V.center),Tt.setValue(R,"modelViewMatrix",V.modelViewMatrix),Tt.setValue(R,"normalMatrix",V.normalMatrix),Tt.setValue(R,"modelMatrix",V.matrixWorld),B.uniformsGroups!==void 0){let Rt=B.uniformsGroups;for(let Tr=0,$s=Rt.length;Tr<$s;Tr++){let $y=Rt[Tr];$.update($y,Zn),$.bind($y,Zn)}}return Zn}function rw(_,O){_.ambientLightColor.needsUpdate=O,_.lightProbe.needsUpdate=O,_.directionalLights.needsUpdate=O,_.directionalLightShadows.needsUpdate=O,_.pointLights.needsUpdate=O,_.pointLightShadows.needsUpdate=O,_.spotLights.needsUpdate=O,_.spotLightShadows.needsUpdate=O,_.rectAreaLights.needsUpdate=O,_.hemisphereLights.needsUpdate=O}function sw(_){return _.isMeshLambertMaterial||_.isMeshToonMaterial||_.isMeshPhongMaterial||_.isMeshStandardMaterial||_.isShadowMaterial||_.isShaderMaterial&&_.lights===!0}this.getActiveCubeFace=function(){return G},this.getActiveMipmapLevel=function(){return W},this.getRenderTarget=function(){return N},this.setRenderTargetTextures=function(_,O,z){let B=M.get(_);B.__autoAllocateDepthBuffer=_.resolveDepthBuffer===!1,B.__autoAllocateDepthBuffer===!1&&(B.__useRenderToTexture=!1),M.get(_.texture).__webglTexture=O,M.get(_.depthTexture).__webglTexture=B.__autoAllocateDepthBuffer?void 0:z,B.__hasExternalTextures=!0},this.setRenderTargetFramebuffer=function(_,O){let z=M.get(_);z.__webglFramebuffer=O,z.__useDefaultFramebuffer=O===void 0};let ow=R.createFramebuffer();this.setRenderTarget=function(_,O=0,z=0){N=_,G=O,W=z;let B=null,V=!1,me=!1;if(_){let pe=M.get(_);if(pe.__useDefaultFramebuffer!==void 0){ue.bindFramebuffer(R.FRAMEBUFFER,pe.__webglFramebuffer),ee.copy(_.viewport),te.copy(_.scissor),he=_.scissorTest,ue.viewport(ee),ue.scissor(te),ue.setScissorTest(he),H=-1;return}else if(pe.__webglFramebuffer===void 0)v.setupRenderTarget(_);else if(pe.__hasExternalTextures)v.rebindTextures(_,M.get(_.texture).__webglTexture,M.get(_.depthTexture).__webglTexture);else if(_.depthBuffer){let We=_.depthTexture;if(pe.__boundDepthTexture!==We){if(We!==null&&M.has(We)&&(_.width!==We.image.width||_.height!==We.image.height))throw new Error("WebGLRenderTarget: Attached DepthTexture is initialized to the incorrect size.");v.setupDepthRenderbuffer(_)}}let Ee=_.texture;(Ee.isData3DTexture||Ee.isDataArrayTexture||Ee.isCompressedArrayTexture)&&(me=!0);let Te=M.get(_).__webglFramebuffer;_.isWebGLCubeRenderTarget?(Array.isArray(Te[O])?B=Te[O][z]:B=Te[O],V=!0):_.samples>0&&v.useMultisampledRTT(_)===!1?B=M.get(_).__webglMultisampledFramebuffer:Array.isArray(Te)?B=Te[z]:B=Te,ee.copy(_.viewport),te.copy(_.scissor),he=_.scissorTest}else ee.copy(se).multiplyScalar($e).floor(),te.copy(Fe).multiplyScalar($e).floor(),he=Ve;if(z!==0&&(B=ow),ue.bindFramebuffer(R.FRAMEBUFFER,B)&&ue.drawBuffers(_,B),ue.viewport(ee),ue.scissor(te),ue.setScissorTest(he),V){let pe=M.get(_.texture);R.framebufferTexture2D(R.FRAMEBUFFER,R.COLOR_ATTACHMENT0,R.TEXTURE_CUBE_MAP_POSITIVE_X+O,pe.__webglTexture,z)}else if(me){let pe=O;for(let Ee=0;Ee<_.textures.length;Ee++){let Te=M.get(_.textures[Ee]);R.framebufferTextureLayer(R.FRAMEBUFFER,R.COLOR_ATTACHMENT0+Ee,Te.__webglTexture,z,pe)}}else if(_!==null&&z!==0){let pe=M.get(_.texture);R.framebufferTexture2D(R.FRAMEBUFFER,R.COLOR_ATTACHMENT0,R.TEXTURE_2D,pe.__webglTexture,z)}H=-1},this.readRenderTargetPixels=function(_,O,z,B,V,me,be,pe=0){if(!(_&&_.isWebGLRenderTarget)){Le("WebGLRenderer.readRenderTargetPixels: renderTarget is not THREE.WebGLRenderTarget.");return}let Ee=M.get(_).__webglFramebuffer;if(_.isWebGLCubeRenderTarget&&be!==void 0&&(Ee=Ee[be]),Ee){ue.bindFramebuffer(R.FRAMEBUFFER,Ee);try{let Te=_.textures[pe],We=Te.format,Ke=Te.type;if(_.textures.length>1&&R.readBuffer(R.COLOR_ATTACHMENT0+pe),!It.textureFormatReadable(We)){Le("WebGLRenderer.readRenderTargetPixels: renderTarget is not in RGBA or implementation defined format.");return}if(!It.textureTypeReadable(Ke)){Le("WebGLRenderer.readRenderTargetPixels: renderTarget is not in UnsignedByteType or implementation defined type.");return}O>=0&&O<=_.width-B&&z>=0&&z<=_.height-V&&R.readPixels(O,z,B,V,I.convert(We),I.convert(Ke),me)}finally{let Te=N!==null?M.get(N).__webglFramebuffer:null;ue.bindFramebuffer(R.FRAMEBUFFER,Te)}}},this.readRenderTargetPixelsAsync=function(_,O,z,B,V,me,be,pe=0){return qs(this,null,function*(){if(!(_&&_.isWebGLRenderTarget))throw new Error("THREE.WebGLRenderer.readRenderTargetPixels: renderTarget is not THREE.WebGLRenderTarget.");let Ee=M.get(_).__webglFramebuffer;if(_.isWebGLCubeRenderTarget&&be!==void 0&&(Ee=Ee[be]),Ee)if(O>=0&&O<=_.width-B&&z>=0&&z<=_.height-V){ue.bindFramebuffer(R.FRAMEBUFFER,Ee);let Te=_.textures[pe],We=Te.format,Ke=Te.type;if(_.textures.length>1&&R.readBuffer(R.COLOR_ATTACHMENT0+pe),!It.textureFormatReadable(We))throw new Error("THREE.WebGLRenderer.readRenderTargetPixelsAsync: renderTarget is not in RGBA or implementation defined format.");if(!It.textureTypeReadable(Ke))throw new Error("THREE.WebGLRenderer.readRenderTargetPixelsAsync: renderTarget is not in UnsignedByteType or implementation defined type.");let Ae=R.createBuffer();R.bindBuffer(R.PIXEL_PACK_BUFFER,Ae),R.bufferData(R.PIXEL_PACK_BUFFER,me.byteLength,R.STREAM_READ),R.readPixels(O,z,B,V,I.convert(We),I.convert(Ke),0);let Et=N!==null?M.get(N).__webglFramebuffer:null;ue.bindFramebuffer(R.FRAMEBUFFER,Et);let Gt=R.fenceSync(R.SYNC_GPU_COMMANDS_COMPLETE,0);return R.flush(),yield ZS(R,Gt,4),R.bindBuffer(R.PIXEL_PACK_BUFFER,Ae),R.getBufferSubData(R.PIXEL_PACK_BUFFER,0,me),R.deleteBuffer(Ae),R.deleteSync(Gt),me}else throw new Error("THREE.WebGLRenderer.readRenderTargetPixelsAsync: requested read bounds are out of range.")})},this.copyFramebufferToTexture=function(_,O=null,z=0){let B=Math.pow(2,-z),V=Math.floor(_.image.width*B),me=Math.floor(_.image.height*B),be=O!==null?O.x:0,pe=O!==null?O.y:0;v.setTexture2D(_,0),R.copyTexSubImage2D(R.TEXTURE_2D,z,0,0,be,pe,V,me),ue.unbindTexture()};let aw=R.createFramebuffer(),cw=R.createFramebuffer();this.copyTextureToTexture=function(_,O,z=null,B=null,V=0,me=0){let be,pe,Ee,Te,We,Ke,Ae,Et,Gt,Bt=_.isCompressedTexture?_.mipmaps[me]:_.image;if(z!==null)be=z.max.x-z.min.x,pe=z.max.y-z.min.y,Ee=z.isBox3?z.max.z-z.min.z:1,Te=z.min.x,We=z.min.y,Ke=z.isBox3?z.min.z:0;else{let jt=Math.pow(2,-V);be=Math.floor(Bt.width*jt),pe=Math.floor(Bt.height*jt),_.isDataArrayTexture?Ee=Bt.depth:_.isData3DTexture?Ee=Math.floor(Bt.depth*jt):Ee=1,Te=0,We=0,Ke=0}B!==null?(Ae=B.x,Et=B.y,Gt=B.z):(Ae=0,Et=0,Gt=0);let Ct=I.convert(O.format),gn=I.convert(O.type),xe;O.isData3DTexture?(v.setTexture3D(O,0),xe=R.TEXTURE_3D):O.isDataArrayTexture||O.isCompressedArrayTexture?(v.setTexture2DArray(O,0),xe=R.TEXTURE_2D_ARRAY):(v.setTexture2D(O,0),xe=R.TEXTURE_2D),ue.activeTexture(R.TEXTURE0),ue.pixelStorei(R.UNPACK_FLIP_Y_WEBGL,O.flipY),ue.pixelStorei(R.UNPACK_PREMULTIPLY_ALPHA_WEBGL,O.premultiplyAlpha),ue.pixelStorei(R.UNPACK_ALIGNMENT,O.unpackAlignment);let Bn=ue.getParameter(R.UNPACK_ROW_LENGTH),mt=ue.getParameter(R.UNPACK_IMAGE_HEIGHT),Zn=ue.getParameter(R.UNPACK_SKIP_PIXELS),Ti=ue.getParameter(R.UNPACK_SKIP_ROWS),wr=ue.getParameter(R.UNPACK_SKIP_IMAGES);ue.pixelStorei(R.UNPACK_ROW_LENGTH,Bt.width),ue.pixelStorei(R.UNPACK_IMAGE_HEIGHT,Bt.height),ue.pixelStorei(R.UNPACK_SKIP_PIXELS,Te),ue.pixelStorei(R.UNPACK_SKIP_ROWS,We),ue.pixelStorei(R.UNPACK_SKIP_IMAGES,Ke);let Ws=_.isDataArrayTexture||_.isData3DTexture,Tt=O.isDataArrayTexture||O.isData3DTexture;if(_.isDepthTexture){let jt=M.get(_),Cr=M.get(O),Rt=M.get(jt.__renderTarget),Tr=M.get(Cr.__renderTarget);ue.bindFramebuffer(R.READ_FRAMEBUFFER,Rt.__webglFramebuffer),ue.bindFramebuffer(R.DRAW_FRAMEBUFFER,Tr.__webglFramebuffer);for(let $s=0;$s<Ee;$s++)Ws&&(R.framebufferTextureLayer(R.READ_FRAMEBUFFER,R.COLOR_ATTACHMENT0,M.get(_).__webglTexture,V,Ke+$s),R.framebufferTextureLayer(R.DRAW_FRAMEBUFFER,R.COLOR_ATTACHMENT0,M.get(O).__webglTexture,me,Gt+$s)),R.blitFramebuffer(Te,We,be,pe,Ae,Et,be,pe,R.DEPTH_BUFFER_BIT,R.NEAREST);ue.bindFramebuffer(R.READ_FRAMEBUFFER,null),ue.bindFramebuffer(R.DRAW_FRAMEBUFFER,null)}else if(V!==0||_.isRenderTargetTexture||M.has(_)){let jt=M.get(_),Cr=M.get(O);ue.bindFramebuffer(R.READ_FRAMEBUFFER,aw),ue.bindFramebuffer(R.DRAW_FRAMEBUFFER,cw);for(let Rt=0;Rt<Ee;Rt++)Ws?R.framebufferTextureLayer(R.READ_FRAMEBUFFER,R.COLOR_ATTACHMENT0,jt.__webglTexture,V,Ke+Rt):R.framebufferTexture2D(R.READ_FRAMEBUFFER,R.COLOR_ATTACHMENT0,R.TEXTURE_2D,jt.__webglTexture,V),Tt?R.framebufferTextureLayer(R.DRAW_FRAMEBUFFER,R.COLOR_ATTACHMENT0,Cr.__webglTexture,me,Gt+Rt):R.framebufferTexture2D(R.DRAW_FRAMEBUFFER,R.COLOR_ATTACHMENT0,R.TEXTURE_2D,Cr.__webglTexture,me),V!==0?R.blitFramebuffer(Te,We,be,pe,Ae,Et,be,pe,R.COLOR_BUFFER_BIT,R.NEAREST):Tt?R.copyTexSubImage3D(xe,me,Ae,Et,Gt+Rt,Te,We,be,pe):R.copyTexSubImage2D(xe,me,Ae,Et,Te,We,be,pe);ue.bindFramebuffer(R.READ_FRAMEBUFFER,null),ue.bindFramebuffer(R.DRAW_FRAMEBUFFER,null)}else Tt?_.isDataTexture||_.isData3DTexture?R.texSubImage3D(xe,me,Ae,Et,Gt,be,pe,Ee,Ct,gn,Bt.data):O.isCompressedArrayTexture?R.compressedTexSubImage3D(xe,me,Ae,Et,Gt,be,pe,Ee,Ct,Bt.data):R.texSubImage3D(xe,me,Ae,Et,Gt,be,pe,Ee,Ct,gn,Bt):_.isDataTexture?R.texSubImage2D(R.TEXTURE_2D,me,Ae,Et,be,pe,Ct,gn,Bt.data):_.isCompressedTexture?R.compressedTexSubImage2D(R.TEXTURE_2D,me,Ae,Et,Bt.width,Bt.height,Ct,Bt.data):R.texSubImage2D(R.TEXTURE_2D,me,Ae,Et,be,pe,Ct,gn,Bt);ue.pixelStorei(R.UNPACK_ROW_LENGTH,Bn),ue.pixelStorei(R.UNPACK_IMAGE_HEIGHT,mt),ue.pixelStorei(R.UNPACK_SKIP_PIXELS,Zn),ue.pixelStorei(R.UNPACK_SKIP_ROWS,Ti),ue.pixelStorei(R.UNPACK_SKIP_IMAGES,wr),me===0&&O.generateMipmaps&&R.generateMipmap(xe),ue.unbindTexture()},this.initRenderTarget=function(_){M.get(_).__webglFramebuffer===void 0&&v.setupRenderTarget(_)},this.initTexture=function(_){_.isCubeTexture?v.setTextureCube(_,0):_.isData3DTexture?v.setTexture3D(_,0):_.isDataArrayTexture||_.isCompressedArrayTexture?v.setTexture2DArray(_,0):v.setTexture2D(_,0),ue.unbindTexture()},this.resetState=function(){G=0,W=0,N=null,ue.reset(),re.reset()},typeof __THREE_DEVTOOLS__<"u"&&__THREE_DEVTOOLS__.dispatchEvent(new CustomEvent("observe",{detail:this}))}get coordinateSystem(){return Mi}get outputColorSpace(){return this._outputColorSpace}set outputColorSpace(e){this._outputColorSpace=e;let t=this.getContext();t.drawingBufferColorSpace=at._getDrawingBufferColorSpace(e),t.unpackColorSpace=at._getUnpackColorSpace()}};var vh=class n{constructor(e){this.platformId=e}scene;camera;renderer;particles;vacuumModel;mouseX=0;mouseY=0;animationId=null;initThree(e){if(vg(this.platformId))try{this.scene=new Lc,this.scene.background=null,this.scene.fog=new Fc(0,.001),this.camera=new hn(75,window.innerWidth/window.innerHeight,.1,1e3),this.camera.position.z=30,this.camera.position.y=5,this.renderer=new ph({canvas:e.nativeElement,alpha:!0,antialias:!0}),this.renderer.setSize(window.innerWidth,window.innerHeight),this.renderer.setPixelRatio(window.devicePixelRatio),this.renderer.setClearColor(0,0),this.createParticles(),this.createVacuumModel(),this.animate(),window.addEventListener("resize",()=>this.onWindowResize()),document.addEventListener("mousemove",t=>{this.mouseX=t.clientX/window.innerWidth*2-1,this.mouseY=t.clientY/window.innerHeight*2-1})}catch(t){console.error("Erreur lors de l'initialisation de Three.js:",t)}}createParticles(){let e=new Tn,t=2e3,i=new Float32Array(t*3);for(let s=0;s<t*3;s+=3)i[s]=(Math.random()-.5)*100,i[s+1]=(Math.random()-.5)*60,i[s+2]=(Math.random()-.5)*50;e.setAttribute("position",new Cn(i,3));let r=new Hs({size:.1,color:9133302,transparent:!0,opacity:.6,blending:Xc});this.particles=new ca(e,r),this.scene.add(this.particles)}createVacuumModel(){this.vacuumModel=new yr;let e=new la(1.5,1.5,2,32),t=new Jr({color:9133302,metalness:.7,roughness:.3,emissive:4988309,emissiveIntensity:.2}),i=new tn(e,t);i.castShadow=!0,i.receiveShadow=!0,this.vacuumModel.add(i);let r=new Zr(2.5,.3,1.8),s=new Jr({color:7153881,metalness:.5,roughness:.4}),o=new tn(r,s);o.position.set(0,-1.2,.8),o.castShadow=!0,this.vacuumModel.add(o);let a=new ua(.4,32,32),c=new Jr({color:2042167,metalness:.8,roughness:.2}),l=new tn(a,c);l.position.set(-1,-1,-.8),this.vacuumModel.add(l);let u=new tn(a,c);u.position.set(1,-1,-.8),this.vacuumModel.add(u);let f=new la(.2,.2,1.5,8),d=new Jr({color:10265519,metalness:.9,roughness:.1}),h=new tn(f,d);h.position.set(0,.8,-1),h.rotation.x=.5,this.vacuumModel.add(h);let g=new ua(2,32,32),x=new Vs({color:9133302,transparent:!0,opacity:.1,side:mn}),m=new tn(g,x);this.vacuumModel.add(m),this.vacuumModel.position.y=-5,this.vacuumModel.castShadow=!0,this.scene.add(this.vacuumModel);let p=new Tn,b=500,w=new Float32Array(b*3);for(let T=0;T<b*3;T+=3)w[T]=(Math.random()-.5)*200,w[T+1]=(Math.random()-.5)*100,w[T+2]=(Math.random()-.5)*100-50;p.setAttribute("position",new Cn(w,3));let S=new Hs({size:.05,color:16777215,transparent:!0,opacity:.8}),D=new ca(p,S);this.scene.add(D);function E(){D.rotation.y+=5e-4,D.rotation.x+=3e-4,requestAnimationFrame(E)}E();let A=new $c(4210752);this.scene.add(A);let y=new Wc(16777215,1);y.position.set(5,10,7),y.castShadow=!0,this.scene.add(y);let C=new fa(9133302,.5);C.position.set(0,0,-5),this.scene.add(C);let P=new fa(16777215,.3);P.position.set(3,2,4),this.scene.add(P)}animate(){!this.scene||!this.camera||!this.renderer||(this.animationId=requestAnimationFrame(()=>this.animate()),this.particles&&(this.particles.rotation.y+=5e-4,this.particles.rotation.x+=3e-4),this.vacuumModel&&(this.vacuumModel.rotation.y=this.mouseX*.5,this.vacuumModel.rotation.x=this.mouseY*.3,this.vacuumModel.position.y=-5+Math.sin(Date.now()*.001)*.2),this.camera.position.x+=(this.mouseX*.5-this.camera.position.x)*.05,this.camera.position.y+=(-this.mouseY*.3-this.camera.position.y)*.05,this.camera.lookAt(0,0,0),this.renderer.render(this.scene,this.camera))}onWindowResize(){!this.camera||!this.renderer||(this.camera.aspect=window.innerWidth/window.innerHeight,this.camera.updateProjectionMatrix(),this.renderer.setSize(window.innerWidth,window.innerHeight))}dispose(){this.animationId&&cancelAnimationFrame(this.animationId),this.renderer&&this.renderer.dispose(),window.removeEventListener("resize",()=>this.onWindowResize())}static \u0275fac=function(t){return new(t||n)(Ye(ws))};static \u0275prov=Ne({token:n,factory:n.\u0275fac,providedIn:"root"})};var z2=["threeCanvas"],yh=class n{constructor(e){this.threeService=e}threeCanvas;ngAfterViewInit(){this.threeService.initThree(this.threeCanvas)}scrollToContact(){let e=document.getElementById("contact");e&&e.scrollIntoView({behavior:"smooth",block:"start"})}static \u0275fac=function(t){return new(t||n)(ft(vh))};static \u0275cmp=_n({type:n,selectors:[["app-hero"]],viewQuery:function(t,i){if(t&1&&IM(z2,5),t&2){let r;RM(r=NM())&&(i.threeCanvas=r.first)}},decls:39,vars:0,consts:[["threeCanvas",""],["id","accueil",1,"hero"],[1,"three-canvas"],[1,"hero-overlay"],[1,"container","hero-content"],[1,"hero-text"],[1,"fade-in-up"],[1,"gradient-text"],[1,"fade-in-up",2,"animation-delay","0.2s"],[1,"hero-buttons","fade-in-up",2,"animation-delay","0.4s"],[1,"btn","btn-primary",3,"click"],[1,"fas","fa-arrow-right"],[1,"btn","btn-outline",3,"click"],[1,"fas","fa-phone"],[1,"hero-stats","fade-in-up",2,"animation-delay","0.6s"],[1,"stat"],[1,"stat-number"],[1,"stat-label"],[1,"scroll-indicator"],[1,"mouse"],[1,"arrow"]],template:function(t,i){if(t&1){let r=Fi();q(0,"section",1),Ie(1,"canvas",2,0)(3,"div",3),q(4,"div",4)(5,"div",5)(6,"h1",6),de(7," Redonnez vie \xE0 vos surfaces avec "),q(8,"span",7),de(9,"Sama Nourou Company"),Y()(),q(10,"p",8),de(11," Nettoyage professionnel de qualit\xE9 pour vos moquettes, fauteuils et voitures "),Y(),q(12,"div",9)(13,"button",10),ht("click",function(){return pi(r),mi(i.scrollToContact())}),de(14," Demander un devis "),Ie(15,"i",11),Y(),q(16,"button",12),ht("click",function(){return pi(r),mi(i.scrollToContact())}),Ie(17,"i",13),de(18," Nous contacter "),Y()()(),q(19,"div",14)(20,"div",15)(21,"div",16),de(22,"500+"),Y(),q(23,"div",17),de(24,"Clients satisfaits"),Y()(),q(25,"div",15)(26,"div",16),de(27,"98%"),Y(),q(28,"div",17),de(29,"Taux de satisfaction"),Y()(),q(30,"div",15)(31,"div",16),de(32,"24/7"),Y(),q(33,"div",17),de(34,"Service disponible"),Y()()()(),q(35,"div",18),Ie(36,"div",19),q(37,"div",20),de(38,"\u2193"),Y()()()}},dependencies:[Sn],styles:['.hero[_ngcontent-%COMP%]{position:relative;min-height:100vh;display:flex;align-items:center;overflow:hidden;background:linear-gradient(135deg,var(--bg-primary) 0%,var(--bg-secondary) 100%)}.three-canvas[_ngcontent-%COMP%]{position:absolute;top:0;left:0;width:100%;height:100%;z-index:0;pointer-events:none}.hero-overlay[_ngcontent-%COMP%]{position:absolute;inset:0;background:radial-gradient(circle,transparent 0%,var(--bg-primary) 100%);opacity:.7;z-index:1}.hero-content[_ngcontent-%COMP%]{position:relative;z-index:2;width:100%}.hero-text[_ngcontent-%COMP%]{text-align:center;max-width:800px;margin:0 auto}.hero-text[_ngcontent-%COMP%]   h1[_ngcontent-%COMP%]{font-size:3.5rem;font-weight:800;margin-bottom:1.5rem;line-height:1.2}.gradient-text[_ngcontent-%COMP%]{background:linear-gradient(135deg,var(--primary-color),var(--primary-light));-webkit-background-clip:text;background-clip:text;color:transparent}.hero-text[_ngcontent-%COMP%]   p[_ngcontent-%COMP%]{font-size:1.2rem;color:var(--text-secondary);margin-bottom:2rem}.hero-buttons[_ngcontent-%COMP%]{display:flex;gap:1rem;justify-content:center;flex-wrap:wrap}.hero-buttons[_ngcontent-%COMP%]   .btn[_ngcontent-%COMP%]   i[_ngcontent-%COMP%]{margin-left:8px;transition:var(--transition)}.hero-buttons[_ngcontent-%COMP%]   .btn[_ngcontent-%COMP%]:hover   i[_ngcontent-%COMP%]{transform:translate(5px)}.hero-stats[_ngcontent-%COMP%]{display:flex;justify-content:center;gap:4rem;margin-top:4rem;flex-wrap:wrap}.stat[_ngcontent-%COMP%]{text-align:center}.stat-number[_ngcontent-%COMP%]{font-size:2.5rem;font-weight:800;color:var(--primary-color);margin-bottom:.5rem}.stat-label[_ngcontent-%COMP%]{color:var(--text-secondary);font-weight:500}.scroll-indicator[_ngcontent-%COMP%]{position:absolute;bottom:30px;left:50%;transform:translate(-50%);display:flex;flex-direction:column;align-items:center;gap:10px;z-index:2;animation:_ngcontent-%COMP%_bounce 2s infinite}.mouse[_ngcontent-%COMP%]{width:26px;height:40px;border:2px solid var(--text-secondary);border-radius:20px;position:relative}.mouse[_ngcontent-%COMP%]:before{content:"";width:4px;height:8px;background:var(--primary-color);position:absolute;top:8px;left:50%;transform:translate(-50%);border-radius:2px;animation:_ngcontent-%COMP%_scroll 2s infinite}.arrow[_ngcontent-%COMP%]{color:var(--text-secondary);font-size:1.2rem}@keyframes _ngcontent-%COMP%_bounce{0%,to{transform:translate(-50%) translateY(0)}50%{transform:translate(-50%) translateY(10px)}}@keyframes _ngcontent-%COMP%_scroll{0%{opacity:1;transform:translate(-50%) translateY(0)}to{opacity:0;transform:translate(-50%) translateY(20px)}}@media (max-width: 768px){.hero-text[_ngcontent-%COMP%]   h1[_ngcontent-%COMP%]{font-size:2rem}.hero-text[_ngcontent-%COMP%]   p[_ngcontent-%COMP%]{font-size:1rem}.hero-stats[_ngcontent-%COMP%]{gap:2rem;margin-top:2rem}.stat-number[_ngcontent-%COMP%]{font-size:1.8rem}.hero-buttons[_ngcontent-%COMP%]{flex-direction:column;align-items:center}.hero-buttons[_ngcontent-%COMP%]   .btn[_ngcontent-%COMP%]{width:100%;max-width:250px}}.hero[_ngcontent-%COMP%]{background:linear-gradient(135deg,#8b5cf60d,#6d28d914,#8b5cf60d)}']})};var xa=class n{constructor(){}getServiceImages(){return{moquette:"assets/images/services/moquette.jpg",fauteuil:"assets/images/services/fauteuille.jpg",voiture:"assets/images/services/voiture.jpg"}}getAboutImage(){return"/assets/images/about/team.jpg"}static \u0275fac=function(t){return new(t||n)};static \u0275prov=Ne({token:n,factory:n.\u0275fac,providedIn:"root"})};function G2(n,e){if(n&1&&(q(0,"li"),Ie(1,"i",26),q(2,"span"),de(3),Y()()),n&2){let t=e.$implicit;Pe(3),gi(t)}}function j2(n,e){if(n&1){let t=Fi();q(0,"div",16)(1,"div",17),Ie(2,"img",18)(3,"div",19),Y(),q(4,"div",20),Ie(5,"i"),Y(),q(6,"div",21)(7,"h3"),de(8),Y(),q(9,"p"),de(10),Y(),q(11,"ul",22),on(12,G2,4,1,"li",23),Y(),q(13,"button",24),ht("click",function(){pi(t);let r=lr();return mi(r.scrollToContact())}),de(14," En savoir plus "),Ie(15,"i",25),Y()()()}if(n&2){let t=e.$implicit,i=e.index;To("animation-delay",i*.1+"s"),Pe(2),At("src",t.image,Cs)("alt",t.title),Pe(3),cr(t.icon),Pe(3),gi(t.title),Pe(2),gi(t.description),Pe(2),At("ngForOf",t.features)}}function W2(n,e){if(n&1&&(q(0,"li"),Ie(1,"i",26),q(2,"span"),de(3),Y()()),n&2){let t=e.$implicit;Pe(3),gi(t)}}function $2(n,e){if(n&1){let t=Fi();q(0,"div",27)(1,"div",28)(2,"div",17),Ie(3,"img",18)(4,"div",19),Y(),q(5,"div",20),Ie(6,"i"),Y(),q(7,"div",21)(8,"h3"),de(9),Y(),q(10,"p"),de(11),Y(),q(12,"ul",22),on(13,W2,4,1,"li",23),Y(),q(14,"button",24),ht("click",function(){pi(t);let r=lr();return mi(r.scrollToContact())}),de(15," En savoir plus "),Ie(16,"i",25),Y()()()()}if(n&2){let t=e.$implicit;Pe(3),At("src",t.image,Cs)("alt",t.title),Pe(3),cr(t.icon),Pe(3),gi(t.title),Pe(2),gi(t.description),Pe(2),At("ngForOf",t.features)}}function q2(n,e){if(n&1){let t=Fi();q(0,"span",29),ht("click",function(){let r=pi(t).index,s=lr();return mi(s.selectService(r))}),Y()}if(n&2){let t=e.index,i=lr();Fn("active",t===i.currentService)}}var _h=class n{constructor(e){this.imageService=e}services=[];ngOnInit(){let e=this.imageService.getServiceImages();this.services=[{icon:"fas fa-carpet",title:"NETTOYAGE DE MOQUETTES",description:"Nettoyage en profondeur de vos moquettes et tapis. \xC9limination des taches, acariens et allerg\xE8nes.",features:["Extraction \xE0 chaud","Anti-taches","D\xE9sinfection","S\xE9chage rapide"],image:e.moquette,color:"#8b5cf6"},{icon:"fas fa-couch",title:"NETTOYAGE DE FAUTEUILS",description:"Nettoyage professionnel de tous types de fauteuils et canap\xE9s (tissu, cuir, velours).",features:["Nettoyage vapeur","Traitement cuir","Anti-acarien","Protection"],image:e.fauteuil,color:"#7c3aed"},{icon:"fas fa-car",title:"NETTOYAGE DE VOITURES",description:"Nettoyage complet int\xE9rieur/ext\xE9rieur de votre v\xE9hicule. R\xE9sultats impeccables.",features:["Lavage haute pression","Nettoyage si\xE8ges","Vitres sans traces","Onglerie"],image:e.voiture,color:"#6d28d9"}]}currentService=0;nextService(){this.currentService=(this.currentService+1)%this.services.length}prevService(){this.currentService=(this.currentService-1+this.services.length)%this.services.length}selectService(e){this.currentService=e}scrollToContact(){let e=document.getElementById("contact");e&&e.scrollIntoView({behavior:"smooth",block:"start"})}static \u0275fac=function(t){return new(t||n)(ft(xa))};static \u0275cmp=_n({type:n,selectors:[["app-services"]],decls:18,vars:5,consts:[["id","services",1,"services","section"],[1,"container"],[1,"section-title","scroll-animate"],[1,"section-subtitle","scroll-animate"],[1,"services-grid","desktop-view"],["class","service-card scroll-animate",3,"animation-delay",4,"ngFor","ngForOf"],[1,"services-carousel","mobile-view"],[1,"carousel-btn","prev",3,"click"],[1,"fas","fa-chevron-left"],[1,"carousel-container"],[1,"carousel-track"],["class","carousel-slide",4,"ngFor","ngForOf"],[1,"carousel-btn","next",3,"click"],[1,"fas","fa-chevron-right"],[1,"carousel-dots"],["class","dot",3,"active","click",4,"ngFor","ngForOf"],[1,"service-card","scroll-animate"],[1,"service-image"],[3,"src","alt"],[1,"service-overlay"],[1,"service-icon"],[1,"service-content"],[1,"service-features"],[4,"ngFor","ngForOf"],[1,"btn-service",3,"click"],[1,"fas","fa-arrow-right"],[1,"fas","fa-check-circle"],[1,"carousel-slide"],[1,"service-card"],[1,"dot",3,"click"]],template:function(t,i){t&1&&(q(0,"section",0)(1,"div",1)(2,"h2",2),de(3,"Nos Services"),Y(),q(4,"p",3),de(5," Des prestations sur mesure pour tous vos besoins de nettoyage "),Y(),q(6,"div",4),on(7,j2,16,9,"div",5),Y(),q(8,"div",6)(9,"button",7),ht("click",function(){return i.prevService()}),Ie(10,"i",8),Y(),q(11,"div",9)(12,"div",10),on(13,$2,17,7,"div",11),Y()(),q(14,"button",12),ht("click",function(){return i.nextService()}),Ie(15,"i",13),Y(),q(16,"div",14),on(17,q2,1,2,"span",15),Y()()()()),t&2&&(Pe(7),At("ngForOf",i.services),Pe(5),To("transform","translateX(-"+i.currentService*100+"%)"),Pe(),At("ngForOf",i.services),Pe(4),At("ngForOf",i.services))},dependencies:[Sn,kr],styles:[".services[_ngcontent-%COMP%]{background:var(--bg-secondary)}.services-grid[_ngcontent-%COMP%]{display:grid;grid-template-columns:repeat(auto-fit,minmax(350px,1fr));gap:2rem;margin-top:2rem}.service-card[_ngcontent-%COMP%]{position:relative;background:var(--bg-primary);border-radius:20px;overflow:hidden;transition:var(--transition);box-shadow:var(--shadow-md)}.service-card[_ngcontent-%COMP%]:hover{transform:translateY(-10px);box-shadow:var(--shadow-xl)}.service-image[_ngcontent-%COMP%]{position:relative;height:250px;overflow:hidden}.service-image[_ngcontent-%COMP%]   img[_ngcontent-%COMP%]{width:100%;height:100%;object-fit:cover;transition:var(--transition)}.service-card[_ngcontent-%COMP%]:hover   .service-image[_ngcontent-%COMP%]   img[_ngcontent-%COMP%]{transform:scale(1.1)}.service-overlay[_ngcontent-%COMP%]{position:absolute;inset:0;background:linear-gradient(135deg,#8b5cf64d,#6d28d94d)}.service-icon[_ngcontent-%COMP%]{position:absolute;top:20px;right:20px;width:60px;height:60px;background:var(--primary-color);border-radius:50%;display:flex;align-items:center;justify-content:center;color:#fff;font-size:1.8rem;box-shadow:var(--shadow-lg);z-index:1;transition:var(--transition)}.service-card[_ngcontent-%COMP%]:hover   .service-icon[_ngcontent-%COMP%]{transform:rotate(360deg)}.service-content[_ngcontent-%COMP%]{padding:2rem}.service-content[_ngcontent-%COMP%]   h3[_ngcontent-%COMP%]{font-size:1.5rem;margin-bottom:1rem;color:var(--text-primary)}.service-content[_ngcontent-%COMP%]   p[_ngcontent-%COMP%]{color:var(--text-secondary);margin-bottom:1.5rem;line-height:1.6}.service-features[_ngcontent-%COMP%]{list-style:none;margin-bottom:1.5rem}.service-features[_ngcontent-%COMP%]   li[_ngcontent-%COMP%]{display:flex;align-items:center;gap:10px;margin-bottom:.75rem;color:var(--text-secondary)}.service-features[_ngcontent-%COMP%]   li[_ngcontent-%COMP%]   i[_ngcontent-%COMP%]{color:var(--primary-color);font-size:1.1rem}.btn-service[_ngcontent-%COMP%]{background:linear-gradient(135deg,var(--primary-color),var(--primary-dark));color:#fff;border:none;padding:10px 24px;border-radius:50px;font-weight:600;cursor:pointer;transition:var(--transition);width:100%}.btn-service[_ngcontent-%COMP%]:hover{transform:translate(5px);box-shadow:var(--shadow-md)}.btn-service[_ngcontent-%COMP%]   i[_ngcontent-%COMP%]{margin-left:8px;transition:var(--transition)}.btn-service[_ngcontent-%COMP%]:hover   i[_ngcontent-%COMP%]{transform:translate(5px)}.mobile-view[_ngcontent-%COMP%]{display:none}.services-carousel[_ngcontent-%COMP%]{position:relative;overflow:hidden;margin-top:2rem}.carousel-container[_ngcontent-%COMP%]{overflow:hidden;width:100%}.carousel-track[_ngcontent-%COMP%]{display:flex;transition:transform .5s ease}.carousel-slide[_ngcontent-%COMP%]{min-width:100%;padding:1rem}.carousel-btn[_ngcontent-%COMP%]{position:absolute;top:50%;transform:translateY(-50%);width:40px;height:40px;background:var(--primary-color);border:none;border-radius:50%;color:#fff;cursor:pointer;z-index:10;transition:var(--transition)}.carousel-btn[_ngcontent-%COMP%]:hover{background:var(--primary-dark);transform:translateY(-50%) scale(1.1)}.carousel-btn.prev[_ngcontent-%COMP%]{left:10px}.carousel-btn.next[_ngcontent-%COMP%]{right:10px}.carousel-dots[_ngcontent-%COMP%]{display:flex;justify-content:center;gap:10px;margin-top:1rem}.dot[_ngcontent-%COMP%]{width:10px;height:10px;border-radius:50%;background:var(--text-secondary);cursor:pointer;transition:var(--transition)}.dot.active[_ngcontent-%COMP%]{width:30px;background:var(--primary-color)}@media (max-width: 768px){.desktop-view[_ngcontent-%COMP%]{display:none}.mobile-view[_ngcontent-%COMP%]{display:block}.service-card[_ngcontent-%COMP%]{margin:0 1rem}}"]})};function X2(n,e){if(n&1&&(q(0,"div",15)(1,"div",16),Ie(2,"i"),Y(),q(3,"h3"),de(4),Y(),q(5,"p"),de(6),Y()()),n&2){let t=e.$implicit;Pe(2),cr(t.icon),Pe(2),gi(t.title),Pe(2),gi(t.description)}}var xh=class n{constructor(e){this.imageService=e}aboutImage="";advantages=[{icon:"fas fa-medal",title:"PROFESSIONNALISME",description:"Une \xE9quipe qualifi\xE9e et form\xE9e aux techniques les plus r\xE9centes"},{icon:"fas fa-rocket",title:"RAPIDIT\xC9",description:"Intervention rapide et r\xE9sultats imm\xE9diats pour votre satisfaction"},{icon:"fas fa-star",title:"QUALIT\xC9",description:"Des prestations haut de gamme avec des produits \xE9cologiques"}];ngOnInit(){this.aboutImage=this.imageService.getAboutImage()}static \u0275fac=function(t){return new(t||n)(ft(xa))};static \u0275cmp=_n({type:n,selectors:[["app-about"]],decls:29,vars:2,consts:[["id","apropos",1,"about","section"],[1,"container"],[1,"about-content"],[1,"about-text","scroll-animate"],[1,"section-title"],[1,"about-description"],[1,"advantages-grid"],["class","advantage-card",4,"ngFor","ngForOf"],[1,"about-stats"],[1,"stat-item"],[1,"stat-number"],[1,"stat-label"],[1,"about-image","scroll-animate"],["alt","\xC9quipe professionnelle de nettoyage",3,"src"],[1,"image-overlay"],[1,"advantage-card"],[1,"advantage-icon"]],template:function(t,i){t&1&&(q(0,"section",0)(1,"div",1)(2,"div",2)(3,"div",3)(4,"h2",4),de(5,"\xC0 PROPOS DE NOUS"),Y(),q(6,"p",5),de(7," Sama Nourou Company est une entreprise sp\xE9cialis\xE9e dans le nettoyage professionnel de haute qualit\xE9. Forts de plusieurs ann\xE9es d'exp\xE9rience, nous mettons notre savoir-faire au service de nos clients pour redonner \xE9clat et propret\xE9 \xE0 leurs surfaces. "),Y(),q(8,"div",6),on(9,X2,7,4,"div",7),Y(),q(10,"div",8)(11,"div",9)(12,"div",10),de(13,"10+"),Y(),q(14,"div",11),de(15,"Ann\xE9es d'exp\xE9rience"),Y()(),q(16,"div",9)(17,"div",10),de(18,"5000+"),Y(),q(19,"div",11),de(20,"Projets r\xE9alis\xE9s"),Y()(),q(21,"div",9)(22,"div",10),de(23,"100%"),Y(),q(24,"div",11),de(25,"Clients satisfaits"),Y()()()(),q(26,"div",12),Ie(27,"img",13)(28,"div",14),Y()()()()),t&2&&(Pe(9),At("ngForOf",i.advantages),Pe(18),At("src",i.aboutImage,Cs))},dependencies:[Sn,kr],styles:[".about[_ngcontent-%COMP%]{background:var(--bg-primary)}.about-content[_ngcontent-%COMP%]{display:grid;grid-template-columns:1fr 1fr;gap:4rem;align-items:center}.about-description[_ngcontent-%COMP%]{font-size:1.1rem;color:var(--text-secondary);margin-bottom:2rem;line-height:1.8}.advantages-grid[_ngcontent-%COMP%]{display:grid;grid-template-columns:repeat(auto-fit,minmax(200px,1fr));gap:1.5rem;margin-bottom:2rem}.advantage-card[_ngcontent-%COMP%]{text-align:center;padding:1.5rem;background:var(--bg-secondary);border-radius:15px;transition:var(--transition)}.advantage-card[_ngcontent-%COMP%]:hover{transform:translateY(-5px);box-shadow:var(--shadow-md)}.advantage-icon[_ngcontent-%COMP%]{width:60px;height:60px;background:linear-gradient(135deg,var(--primary-color),var(--primary-dark));border-radius:50%;display:flex;align-items:center;justify-content:center;margin:0 auto 1rem;color:#fff;font-size:1.5rem}.advantage-card[_ngcontent-%COMP%]   h3[_ngcontent-%COMP%]{font-size:1.2rem;margin-bottom:.5rem;color:var(--text-primary)}.advantage-card[_ngcontent-%COMP%]   p[_ngcontent-%COMP%]{color:var(--text-secondary);font-size:.9rem}.about-stats[_ngcontent-%COMP%]{display:flex;justify-content:space-around;padding-top:2rem;border-top:2px solid var(--border-color)}.stat-item[_ngcontent-%COMP%]{text-align:center}.stat-item[_ngcontent-%COMP%]   .stat-number[_ngcontent-%COMP%]{font-size:2rem;font-weight:800;color:var(--primary-color);margin-bottom:.5rem}.stat-item[_ngcontent-%COMP%]   .stat-label[_ngcontent-%COMP%]{color:var(--text-secondary);font-weight:500}.about-image[_ngcontent-%COMP%]{position:relative;border-radius:20px;overflow:hidden;box-shadow:var(--shadow-xl)}.about-image[_ngcontent-%COMP%]   img[_ngcontent-%COMP%]{width:100%;height:auto;display:block;transition:var(--transition)}.about-image[_ngcontent-%COMP%]:hover   img[_ngcontent-%COMP%]{transform:scale(1.05)}.image-overlay[_ngcontent-%COMP%]{position:absolute;inset:0;background:linear-gradient(135deg,#8b5cf633,#6d28d933);pointer-events:none}@media (max-width: 968px){.about-content[_ngcontent-%COMP%]{grid-template-columns:1fr;gap:2rem}.about-image[_ngcontent-%COMP%]{order:-1}.advantages-grid[_ngcontent-%COMP%]{grid-template-columns:1fr}.about-stats[_ngcontent-%COMP%]{flex-direction:column;gap:1rem}}"]})};var UE=(()=>{class n{_renderer;_elementRef;onChange=t=>{};onTouched=()=>{};constructor(t,i){this._renderer=t,this._elementRef=i}setProperty(t,i){this._renderer.setProperty(this._elementRef.nativeElement,t,i)}registerOnTouched(t){this.onTouched=t}registerOnChange(t){this.onChange=t}setDisabledState(t){this.setProperty("disabled",t)}static \u0275fac=function(i){return new(i||n)(ft(wo),ft(Pr))};static \u0275dir=xn({type:n})}return n})(),Y2=(()=>{class n extends UE{static \u0275fac=(()=>{let t;return function(r){return(t||(t=bo(n)))(r||n)}})();static \u0275dir=xn({type:n,features:[ar]})}return n})(),BE=new Re("");var Z2={provide:BE,useExisting:bs(()=>Dh),multi:!0};function J2(){let n=ni()?ni().getUserAgent():"";return/android (\d+)/.test(n.toLowerCase())}var K2=new Re(""),Dh=(()=>{class n extends UE{_compositionMode;_composing=!1;constructor(t,i,r){super(t,i),this._compositionMode=r,this._compositionMode==null&&(this._compositionMode=!J2())}writeValue(t){let i=t??"";this.setProperty("value",i)}_handleInput(t){(!this._compositionMode||this._compositionMode&&!this._composing)&&this.onChange(t)}_compositionStart(){this._composing=!0}_compositionEnd(t){this._composing=!1,this._compositionMode&&this.onChange(t)}static \u0275fac=function(i){return new(i||n)(ft(wo),ft(Pr),ft(K2,8))};static \u0275dir=xn({type:n,selectors:[["input","formControlName","",3,"type","checkbox"],["textarea","formControlName",""],["input","formControl","",3,"type","checkbox"],["textarea","formControl",""],["input","ngModel","",3,"type","checkbox"],["textarea","ngModel",""],["","ngDefaultControl",""]],hostBindings:function(i,r){i&1&&ht("input",function(o){return r._handleInput(o.target.value)})("blur",function(){return r.onTouched()})("compositionstart",function(){return r._compositionStart()})("compositionend",function(o){return r._compositionEnd(o.target.value)})},standalone:!1,features:[Ka([Z2]),ar]})}return n})();function Q2(n){return n==null||ek(n)===0}function ek(n){return n==null?null:Array.isArray(n)||typeof n=="string"?n.length:n instanceof Set?n.size:null}var Ry=new Re(""),VE=new Re("");function tk(n){return Q2(n.value)?{required:!0}:null}function IE(n){return null}function HE(n){return n!=null}function zE(n){return Ds(n)?Vt(n):n}function GE(n){let e={};return n.forEach(t=>{e=t!=null?le(le({},e),t):e}),Object.keys(e).length===0?null:e}function jE(n,e){return e.map(t=>t(n))}function nk(n){return!n.validate}function WE(n){return n.map(e=>nk(e)?e:t=>e.validate(t))}function ik(n){if(!n)return null;let e=n.filter(HE);return e.length==0?null:function(t){return GE(jE(t,e))}}function Ny(n){return n!=null?ik(WE(n)):null}function rk(n){if(!n)return null;let e=n.filter(HE);return e.length==0?null:function(t){let i=jE(t,e).map(zE);return lp(i).pipe(lt(GE))}}function Py(n){return n!=null?rk(WE(n)):null}function RE(n,e){return n===null?[e]:Array.isArray(n)?[...n,e]:[n,e]}function sk(n){return n._rawValidators}function ok(n){return n._rawAsyncValidators}function Dy(n){return n?Array.isArray(n)?n:[n]:[]}function bh(n,e){return Array.isArray(n)?n.includes(e):n===e}function NE(n,e){let t=Dy(e);return Dy(n).forEach(r=>{bh(t,r)||t.push(r)}),t}function PE(n,e){return Dy(e).filter(t=>!bh(n,t))}var Sh=class{get value(){return this.control?this.control.value:null}get valid(){return this.control?this.control.valid:null}get invalid(){return this.control?this.control.invalid:null}get pending(){return this.control?this.control.pending:null}get disabled(){return this.control?this.control.disabled:null}get enabled(){return this.control?this.control.enabled:null}get errors(){return this.control?this.control.errors:null}get pristine(){return this.control?this.control.pristine:null}get dirty(){return this.control?this.control.dirty:null}get touched(){return this.control?this.control.touched:null}get status(){return this.control?this.control.status:null}get untouched(){return this.control?this.control.untouched:null}get statusChanges(){return this.control?this.control.statusChanges:null}get valueChanges(){return this.control?this.control.valueChanges:null}get path(){return null}_composedValidatorFn;_composedAsyncValidatorFn;_rawValidators=[];_rawAsyncValidators=[];_setValidators(e){this._rawValidators=e||[],this._composedValidatorFn=Ny(this._rawValidators)}_setAsyncValidators(e){this._rawAsyncValidators=e||[],this._composedAsyncValidatorFn=Py(this._rawAsyncValidators)}get validator(){return this._composedValidatorFn||null}get asyncValidator(){return this._composedAsyncValidatorFn||null}_onDestroyCallbacks=[];_registerOnDestroy(e){this._onDestroyCallbacks.push(e)}_invokeOnDestroyCallbacks(){this._onDestroyCallbacks.forEach(e=>e()),this._onDestroyCallbacks=[]}reset(e=void 0){this.control&&this.control.reset(e)}hasError(e,t){return this.control?this.control.hasError(e,t):!1}getError(e,t){return this.control?this.control.getError(e,t):null}},Sa=class extends Sh{name;get formDirective(){return null}get path(){return null}},fl=class extends Sh{_parent=null;name=null;valueAccessor=null},Eh=class{_cd;constructor(e){this._cd=e}get isTouched(){return this._cd?.control?._touched?.(),!!this._cd?.control?.touched}get isUntouched(){return!!this._cd?.control?.untouched}get isPristine(){return this._cd?.control?._pristine?.(),!!this._cd?.control?.pristine}get isDirty(){return!!this._cd?.control?.dirty}get isValid(){return this._cd?.control?._status?.(),!!this._cd?.control?.valid}get isInvalid(){return!!this._cd?.control?.invalid}get isPending(){return!!this._cd?.control?.pending}get isSubmitted(){return this._cd?._submitted?.(),!!this._cd?.submitted}},ak={"[class.ng-untouched]":"isUntouched","[class.ng-touched]":"isTouched","[class.ng-pristine]":"isPristine","[class.ng-dirty]":"isDirty","[class.ng-valid]":"isValid","[class.ng-invalid]":"isInvalid","[class.ng-pending]":"isPending"},F$=tt(le({},ak),{"[class.ng-submitted]":"isSubmitted"}),$E=(()=>{class n extends Eh{constructor(t){super(t)}static \u0275fac=function(i){return new(i||n)(ft(fl,2))};static \u0275dir=xn({type:n,selectors:[["","formControlName",""],["","ngModel",""],["","formControl",""]],hostVars:14,hostBindings:function(i,r){i&2&&Fn("ng-untouched",r.isUntouched)("ng-touched",r.isTouched)("ng-pristine",r.isPristine)("ng-dirty",r.isDirty)("ng-valid",r.isValid)("ng-invalid",r.isInvalid)("ng-pending",r.isPending)},standalone:!1,features:[ar]})}return n})(),qE=(()=>{class n extends Eh{constructor(t){super(t)}static \u0275fac=function(i){return new(i||n)(ft(Sa,10))};static \u0275dir=xn({type:n,selectors:[["","formGroupName",""],["","formArrayName",""],["","ngModelGroup",""],["","formGroup",""],["form",3,"ngNoForm",""],["","ngForm",""]],hostVars:16,hostBindings:function(i,r){i&2&&Fn("ng-untouched",r.isUntouched)("ng-touched",r.isTouched)("ng-pristine",r.isPristine)("ng-dirty",r.isDirty)("ng-valid",r.isValid)("ng-invalid",r.isInvalid)("ng-pending",r.isPending)("ng-submitted",r.isSubmitted)},standalone:!1,features:[ar]})}return n})();var al="VALID",Mh="INVALID",Ma="PENDING",cl="DISABLED",os=class{},wh=class extends os{value;source;constructor(e,t){super(),this.value=e,this.source=t}},ul=class extends os{pristine;source;constructor(e,t){super(),this.pristine=e,this.source=t}},dl=class extends os{touched;source;constructor(e,t){super(),this.touched=e,this.source=t}},ba=class extends os{status;source;constructor(e,t){super(),this.status=e,this.source=t}},Ay=class extends os{source;constructor(e){super(),this.source=e}},Iy=class extends os{source;constructor(e){super(),this.source=e}};function XE(n){return(Ah(n)?n.validators:n)||null}function ck(n){return Array.isArray(n)?Ny(n):n||null}function YE(n,e){return(Ah(e)?e.asyncValidators:n)||null}function lk(n){return Array.isArray(n)?Py(n):n||null}function Ah(n){return n!=null&&!Array.isArray(n)&&typeof n=="object"}function uk(n,e,t){let i=n.controls;if(!(e?Object.keys(i):i).length)throw new Ce(1e3,"");if(!i[t])throw new Ce(1001,"")}function dk(n,e,t){n._forEachChild((i,r)=>{if(t[r]===void 0)throw new Ce(1002,"")})}var Ch=class{_pendingDirty=!1;_hasOwnPendingAsyncValidator=null;_pendingTouched=!1;_onCollectionChange=()=>{};_updateOn;_parent=null;_asyncValidationSubscription;_composedValidatorFn;_composedAsyncValidatorFn;_rawValidators;_rawAsyncValidators;value;constructor(e,t){this._assignValidators(e),this._assignAsyncValidators(t)}get validator(){return this._composedValidatorFn}set validator(e){this._rawValidators=this._composedValidatorFn=e}get asyncValidator(){return this._composedAsyncValidatorFn}set asyncValidator(e){this._rawAsyncValidators=this._composedAsyncValidatorFn=e}get parent(){return this._parent}get status(){return ur(this.statusReactive)}set status(e){ur(()=>this.statusReactive.set(e))}_status=ec(()=>this.statusReactive());statusReactive=Xa(void 0);get valid(){return this.status===al}get invalid(){return this.status===Mh}get pending(){return this.status==Ma}get disabled(){return this.status===cl}get enabled(){return this.status!==cl}errors;get pristine(){return ur(this.pristineReactive)}set pristine(e){ur(()=>this.pristineReactive.set(e))}_pristine=ec(()=>this.pristineReactive());pristineReactive=Xa(!0);get dirty(){return!this.pristine}get touched(){return ur(this.touchedReactive)}set touched(e){ur(()=>this.touchedReactive.set(e))}_touched=ec(()=>this.touchedReactive());touchedReactive=Xa(!1);get untouched(){return!this.touched}_events=new qt;events=this._events.asObservable();valueChanges;statusChanges;get updateOn(){return this._updateOn?this._updateOn:this.parent?this.parent.updateOn:"change"}setValidators(e){this._assignValidators(e)}setAsyncValidators(e){this._assignAsyncValidators(e)}addValidators(e){this.setValidators(NE(e,this._rawValidators))}addAsyncValidators(e){this.setAsyncValidators(NE(e,this._rawAsyncValidators))}removeValidators(e){this.setValidators(PE(e,this._rawValidators))}removeAsyncValidators(e){this.setAsyncValidators(PE(e,this._rawAsyncValidators))}hasValidator(e){return bh(this._rawValidators,e)}hasAsyncValidator(e){return bh(this._rawAsyncValidators,e)}clearValidators(){this.validator=null}clearAsyncValidators(){this.asyncValidator=null}markAsTouched(e={}){let t=this.touched===!1;this.touched=!0;let i=e.sourceControl??this;this._parent&&!e.onlySelf&&this._parent.markAsTouched(tt(le({},e),{sourceControl:i})),t&&e.emitEvent!==!1&&this._events.next(new dl(!0,i))}markAllAsTouched(e={}){this.markAsTouched({onlySelf:!0,emitEvent:e.emitEvent,sourceControl:this}),this._forEachChild(t=>t.markAllAsTouched(e))}markAsUntouched(e={}){let t=this.touched===!0;this.touched=!1,this._pendingTouched=!1;let i=e.sourceControl??this;this._forEachChild(r=>{r.markAsUntouched({onlySelf:!0,emitEvent:e.emitEvent,sourceControl:i})}),this._parent&&!e.onlySelf&&this._parent._updateTouched(e,i),t&&e.emitEvent!==!1&&this._events.next(new dl(!1,i))}markAsDirty(e={}){let t=this.pristine===!0;this.pristine=!1;let i=e.sourceControl??this;this._parent&&!e.onlySelf&&this._parent.markAsDirty(tt(le({},e),{sourceControl:i})),t&&e.emitEvent!==!1&&this._events.next(new ul(!1,i))}markAsPristine(e={}){let t=this.pristine===!1;this.pristine=!0,this._pendingDirty=!1;let i=e.sourceControl??this;this._forEachChild(r=>{r.markAsPristine({onlySelf:!0,emitEvent:e.emitEvent})}),this._parent&&!e.onlySelf&&this._parent._updatePristine(e,i),t&&e.emitEvent!==!1&&this._events.next(new ul(!0,i))}markAsPending(e={}){this.status=Ma;let t=e.sourceControl??this;e.emitEvent!==!1&&(this._events.next(new ba(this.status,t)),this.statusChanges.emit(this.status)),this._parent&&!e.onlySelf&&this._parent.markAsPending(tt(le({},e),{sourceControl:t}))}disable(e={}){let t=this._parentMarkedDirty(e.onlySelf);this.status=cl,this.errors=null,this._forEachChild(r=>{r.disable(tt(le({},e),{onlySelf:!0}))}),this._updateValue();let i=e.sourceControl??this;e.emitEvent!==!1&&(this._events.next(new wh(this.value,i)),this._events.next(new ba(this.status,i)),this.valueChanges.emit(this.value),this.statusChanges.emit(this.status)),this._updateAncestors(tt(le({},e),{skipPristineCheck:t}),this),this._onDisabledChange.forEach(r=>r(!0))}enable(e={}){let t=this._parentMarkedDirty(e.onlySelf);this.status=al,this._forEachChild(i=>{i.enable(tt(le({},e),{onlySelf:!0}))}),this.updateValueAndValidity({onlySelf:!0,emitEvent:e.emitEvent}),this._updateAncestors(tt(le({},e),{skipPristineCheck:t}),this),this._onDisabledChange.forEach(i=>i(!1))}_updateAncestors(e,t){this._parent&&!e.onlySelf&&(this._parent.updateValueAndValidity(e),e.skipPristineCheck||this._parent._updatePristine({},t),this._parent._updateTouched({},t))}setParent(e){this._parent=e}getRawValue(){return this.value}updateValueAndValidity(e={}){if(this._setInitialStatus(),this._updateValue(),this.enabled){let i=this._cancelExistingSubscription();this.errors=this._runValidator(),this.status=this._calculateStatus(),(this.status===al||this.status===Ma)&&this._runAsyncValidator(i,e.emitEvent)}let t=e.sourceControl??this;e.emitEvent!==!1&&(this._events.next(new wh(this.value,t)),this._events.next(new ba(this.status,t)),this.valueChanges.emit(this.value),this.statusChanges.emit(this.status)),this._parent&&!e.onlySelf&&this._parent.updateValueAndValidity(tt(le({},e),{sourceControl:t}))}_updateTreeValidity(e={emitEvent:!0}){this._forEachChild(t=>t._updateTreeValidity(e)),this.updateValueAndValidity({onlySelf:!0,emitEvent:e.emitEvent})}_setInitialStatus(){this.status=this._allControlsDisabled()?cl:al}_runValidator(){return this.validator?this.validator(this):null}_runAsyncValidator(e,t){if(this.asyncValidator){this.status=Ma,this._hasOwnPendingAsyncValidator={emitEvent:t!==!1};let i=zE(this.asyncValidator(this));this._asyncValidationSubscription=i.subscribe(r=>{this._hasOwnPendingAsyncValidator=null,this.setErrors(r,{emitEvent:t,shouldHaveEmitted:e})})}}_cancelExistingSubscription(){if(this._asyncValidationSubscription){this._asyncValidationSubscription.unsubscribe();let e=this._hasOwnPendingAsyncValidator?.emitEvent??!1;return this._hasOwnPendingAsyncValidator=null,e}return!1}setErrors(e,t={}){this.errors=e,this._updateControlsErrors(t.emitEvent!==!1,this,t.shouldHaveEmitted)}get(e){let t=e;return t==null||(Array.isArray(t)||(t=t.split(".")),t.length===0)?null:t.reduce((i,r)=>i&&i._find(r),this)}getError(e,t){let i=t?this.get(t):this;return i&&i.errors?i.errors[e]:null}hasError(e,t){return!!this.getError(e,t)}get root(){let e=this;for(;e._parent;)e=e._parent;return e}_updateControlsErrors(e,t,i){this.status=this._calculateStatus(),e&&this.statusChanges.emit(this.status),(e||i)&&this._events.next(new ba(this.status,t)),this._parent&&this._parent._updateControlsErrors(e,t,i)}_initObservables(){this.valueChanges=new Wt,this.statusChanges=new Wt}_calculateStatus(){return this._allControlsDisabled()?cl:this.errors?Mh:this._hasOwnPendingAsyncValidator||this._anyControlsHaveStatus(Ma)?Ma:this._anyControlsHaveStatus(Mh)?Mh:al}_anyControlsHaveStatus(e){return this._anyControls(t=>t.status===e)}_anyControlsDirty(){return this._anyControls(e=>e.dirty)}_anyControlsTouched(){return this._anyControls(e=>e.touched)}_updatePristine(e,t){let i=!this._anyControlsDirty(),r=this.pristine!==i;this.pristine=i,this._parent&&!e.onlySelf&&this._parent._updatePristine(e,t),r&&this._events.next(new ul(this.pristine,t))}_updateTouched(e={},t){this.touched=this._anyControlsTouched(),this._events.next(new dl(this.touched,t)),this._parent&&!e.onlySelf&&this._parent._updateTouched(e,t)}_onDisabledChange=[];_registerOnCollectionChange(e){this._onCollectionChange=e}_setUpdateStrategy(e){Ah(e)&&e.updateOn!=null&&(this._updateOn=e.updateOn)}_parentMarkedDirty(e){let t=this._parent&&this._parent.dirty;return!e&&!!t&&!this._parent._anyControlsDirty()}_find(e){return null}_assignValidators(e){this._rawValidators=Array.isArray(e)?e.slice():e,this._composedValidatorFn=ck(this._rawValidators)}_assignAsyncValidators(e){this._rawAsyncValidators=Array.isArray(e)?e.slice():e,this._composedAsyncValidatorFn=lk(this._rawAsyncValidators)}},Th=class extends Ch{constructor(e,t,i){super(XE(t),YE(i,t)),this.controls=e,this._initObservables(),this._setUpdateStrategy(t),this._setUpControls(),this.updateValueAndValidity({onlySelf:!0,emitEvent:!!this.asyncValidator})}controls;registerControl(e,t){return this.controls[e]?this.controls[e]:(this.controls[e]=t,t.setParent(this),t._registerOnCollectionChange(this._onCollectionChange),t)}addControl(e,t,i={}){this.registerControl(e,t),this.updateValueAndValidity({emitEvent:i.emitEvent}),this._onCollectionChange()}removeControl(e,t={}){this.controls[e]&&this.controls[e]._registerOnCollectionChange(()=>{}),delete this.controls[e],this.updateValueAndValidity({emitEvent:t.emitEvent}),this._onCollectionChange()}setControl(e,t,i={}){this.controls[e]&&this.controls[e]._registerOnCollectionChange(()=>{}),delete this.controls[e],t&&this.registerControl(e,t),this.updateValueAndValidity({emitEvent:i.emitEvent}),this._onCollectionChange()}contains(e){return this.controls.hasOwnProperty(e)&&this.controls[e].enabled}setValue(e,t={}){dk(this,!0,e),Object.keys(e).forEach(i=>{uk(this,!0,i),this.controls[i].setValue(e[i],{onlySelf:!0,emitEvent:t.emitEvent})}),this.updateValueAndValidity(t)}patchValue(e,t={}){e!=null&&(Object.keys(e).forEach(i=>{let r=this.controls[i];r&&r.patchValue(e[i],{onlySelf:!0,emitEvent:t.emitEvent})}),this.updateValueAndValidity(t))}reset(e={},t={}){this._forEachChild((i,r)=>{i.reset(e?e[r]:null,{onlySelf:!0,emitEvent:t.emitEvent})}),this._updatePristine(t,this),this._updateTouched(t,this),this.updateValueAndValidity(t)}getRawValue(){return this._reduceChildren({},(e,t,i)=>(e[i]=t.getRawValue(),e))}_syncPendingControls(){let e=this._reduceChildren(!1,(t,i)=>i._syncPendingControls()?!0:t);return e&&this.updateValueAndValidity({onlySelf:!0}),e}_forEachChild(e){Object.keys(this.controls).forEach(t=>{let i=this.controls[t];i&&e(i,t)})}_setUpControls(){this._forEachChild(e=>{e.setParent(this),e._registerOnCollectionChange(this._onCollectionChange)})}_updateValue(){this.value=this._reduceValue()}_anyControls(e){for(let[t,i]of Object.entries(this.controls))if(this.contains(t)&&e(i))return!0;return!1}_reduceValue(){let e={};return this._reduceChildren(e,(t,i,r)=>((i.enabled||this.disabled)&&(t[r]=i.value),t))}_reduceChildren(e,t){let i=e;return this._forEachChild((r,s)=>{i=t(i,r,s)}),i}_allControlsDisabled(){for(let e of Object.keys(this.controls))if(this.controls[e].enabled)return!1;return Object.keys(this.controls).length>0||this.disabled}_find(e){return this.controls.hasOwnProperty(e)?this.controls[e]:null}};var Oy=new Re("",{providedIn:"root",factory:()=>Fy}),Fy="always";function fk(n,e){return[...e.path,n]}function ZE(n,e,t=Fy){JE(n,e),e.valueAccessor.writeValue(n.value),(n.disabled||t==="always")&&e.valueAccessor.setDisabledState?.(n.disabled),pk(n,e),gk(n,e),mk(n,e),hk(n,e)}function OE(n,e){n.forEach(t=>{t.registerOnValidatorChange&&t.registerOnValidatorChange(e)})}function hk(n,e){if(e.valueAccessor.setDisabledState){let t=i=>{e.valueAccessor.setDisabledState(i)};n.registerOnDisabledChange(t),e._registerOnDestroy(()=>{n._unregisterOnDisabledChange(t)})}}function JE(n,e){let t=sk(n);e.validator!==null?n.setValidators(RE(t,e.validator)):typeof t=="function"&&n.setValidators([t]);let i=ok(n);e.asyncValidator!==null?n.setAsyncValidators(RE(i,e.asyncValidator)):typeof i=="function"&&n.setAsyncValidators([i]);let r=()=>n.updateValueAndValidity();OE(e._rawValidators,r),OE(e._rawAsyncValidators,r)}function pk(n,e){e.valueAccessor.registerOnChange(t=>{n._pendingValue=t,n._pendingChange=!0,n._pendingDirty=!0,n.updateOn==="change"&&KE(n,e)})}function mk(n,e){e.valueAccessor.registerOnTouched(()=>{n._pendingTouched=!0,n.updateOn==="blur"&&n._pendingChange&&KE(n,e),n.updateOn!=="submit"&&n.markAsTouched()})}function KE(n,e){n._pendingDirty&&n.markAsDirty(),n.setValue(n._pendingValue,{emitModelToViewChange:!1}),e.viewToModelUpdate(n._pendingValue),n._pendingChange=!1}function gk(n,e){let t=(i,r)=>{e.valueAccessor.writeValue(i),r&&e.viewToModelUpdate(i)};n.registerOnChange(t),e._registerOnDestroy(()=>{n._unregisterOnChange(t)})}function vk(n,e){n==null,JE(n,e)}function yk(n,e){if(!n.hasOwnProperty("model"))return!1;let t=n.model;return t.isFirstChange()?!0:!Object.is(e,t.currentValue)}function _k(n){return Object.getPrototypeOf(n.constructor)===Y2}function xk(n,e){n._syncPendingControls(),e.forEach(t=>{let i=t.control;i.updateOn==="submit"&&i._pendingChange&&(t.viewToModelUpdate(i._pendingValue),i._pendingChange=!1)})}function Mk(n,e){if(!e)return null;Array.isArray(e);let t,i,r;return e.forEach(s=>{s.constructor===Dh?t=s:_k(s)?i=s:r=s}),r||i||t||null}var bk={provide:Sa,useExisting:bs(()=>Ly)},ll=Promise.resolve(),Ly=(()=>{class n extends Sa{callSetDisabledState;get submitted(){return ur(this.submittedReactive)}_submitted=ec(()=>this.submittedReactive());submittedReactive=Xa(!1);_directives=new Set;form;ngSubmit=new Wt;options;constructor(t,i,r){super(),this.callSetDisabledState=r,this.form=new Th({},Ny(t),Py(i))}ngAfterViewInit(){this._setUpdateStrategy()}get formDirective(){return this}get control(){return this.form}get path(){return[]}get controls(){return this.form.controls}addControl(t){ll.then(()=>{let i=this._findContainer(t.path);t.control=i.registerControl(t.name,t.control),ZE(t.control,t,this.callSetDisabledState),t.control.updateValueAndValidity({emitEvent:!1}),this._directives.add(t)})}getControl(t){return this.form.get(t.path)}removeControl(t){ll.then(()=>{let i=this._findContainer(t.path);i&&i.removeControl(t.name),this._directives.delete(t)})}addFormGroup(t){ll.then(()=>{let i=this._findContainer(t.path),r=new Th({});vk(r,t),i.registerControl(t.name,r),r.updateValueAndValidity({emitEvent:!1})})}removeFormGroup(t){ll.then(()=>{let i=this._findContainer(t.path);i&&i.removeControl(t.name)})}getFormGroup(t){return this.form.get(t.path)}updateModel(t,i){ll.then(()=>{this.form.get(t.path).setValue(i)})}setValue(t){this.control.setValue(t)}onSubmit(t){return this.submittedReactive.set(!0),xk(this.form,this._directives),this.ngSubmit.emit(t),this.form._events.next(new Ay(this.control)),t?.target?.method==="dialog"}onReset(){this.resetForm()}resetForm(t=void 0){this.form.reset(t),this.submittedReactive.set(!1),this.form._events.next(new Iy(this.form))}_setUpdateStrategy(){this.options&&this.options.updateOn!=null&&(this.form._updateOn=this.options.updateOn)}_findContainer(t){return t.pop(),t.length?this.form.get(t):this.form}static \u0275fac=function(i){return new(i||n)(ft(Ry,10),ft(VE,10),ft(Oy,8))};static \u0275dir=xn({type:n,selectors:[["form",3,"ngNoForm","",3,"formGroup",""],["ng-form"],["","ngForm",""]],hostBindings:function(i,r){i&1&&ht("submit",function(o){return r.onSubmit(o)})("reset",function(){return r.onReset()})},inputs:{options:[0,"ngFormOptions","options"]},outputs:{ngSubmit:"ngSubmit"},exportAs:["ngForm"],standalone:!1,features:[Ka([bk]),ar]})}return n})();function FE(n,e){let t=n.indexOf(e);t>-1&&n.splice(t,1)}function LE(n){return typeof n=="object"&&n!==null&&Object.keys(n).length===2&&"value"in n&&"disabled"in n}var Sk=class extends Ch{defaultValue=null;_onChange=[];_pendingValue;_pendingChange=!1;constructor(e=null,t,i){super(XE(t),YE(i,t)),this._applyFormState(e),this._setUpdateStrategy(t),this._initObservables(),this.updateValueAndValidity({onlySelf:!0,emitEvent:!!this.asyncValidator}),Ah(t)&&(t.nonNullable||t.initialValueIsDefault)&&(LE(e)?this.defaultValue=e.value:this.defaultValue=e)}setValue(e,t={}){this.value=this._pendingValue=e,this._onChange.length&&t.emitModelToViewChange!==!1&&this._onChange.forEach(i=>i(this.value,t.emitViewToModelChange!==!1)),this.updateValueAndValidity(t)}patchValue(e,t={}){this.setValue(e,t)}reset(e=this.defaultValue,t={}){this._applyFormState(e),this.markAsPristine(t),this.markAsUntouched(t),this.setValue(this.value,t),this._pendingChange=!1}_updateValue(){}_anyControls(e){return!1}_allControlsDisabled(){return this.disabled}registerOnChange(e){this._onChange.push(e)}_unregisterOnChange(e){FE(this._onChange,e)}registerOnDisabledChange(e){this._onDisabledChange.push(e)}_unregisterOnDisabledChange(e){FE(this._onDisabledChange,e)}_forEachChild(e){}_syncPendingControls(){return this.updateOn==="submit"&&(this._pendingDirty&&this.markAsDirty(),this._pendingTouched&&this.markAsTouched(),this._pendingChange)?(this.setValue(this._pendingValue,{onlySelf:!0,emitModelToViewChange:!1}),!0):!1}_applyFormState(e){LE(e)?(this.value=this._pendingValue=e.value,e.disabled?this.disable({onlySelf:!0,emitEvent:!1}):this.enable({onlySelf:!0,emitEvent:!1})):this.value=this._pendingValue=e}};var Ek={provide:fl,useExisting:bs(()=>ky)},kE=Promise.resolve(),ky=(()=>{class n extends fl{_changeDetectorRef;callSetDisabledState;control=new Sk;static ngAcceptInputType_isDisabled;_registered=!1;viewModel;name="";isDisabled;model;options;update=new Wt;constructor(t,i,r,s,o,a){super(),this._changeDetectorRef=o,this.callSetDisabledState=a,this._parent=t,this._setValidators(i),this._setAsyncValidators(r),this.valueAccessor=Mk(this,s)}ngOnChanges(t){if(this._checkForErrors(),!this._registered||"name"in t){if(this._registered&&(this._checkName(),this.formDirective)){let i=t.name.previousValue;this.formDirective.removeControl({name:i,path:this._getPath(i)})}this._setUpControl()}"isDisabled"in t&&this._updateDisabled(t),yk(t,this.viewModel)&&(this._updateValue(this.model),this.viewModel=this.model)}ngOnDestroy(){this.formDirective&&this.formDirective.removeControl(this)}get path(){return this._getPath(this.name)}get formDirective(){return this._parent?this._parent.formDirective:null}viewToModelUpdate(t){this.viewModel=t,this.update.emit(t)}_setUpControl(){this._setUpdateStrategy(),this._isStandalone()?this._setUpStandalone():this.formDirective.addControl(this),this._registered=!0}_setUpdateStrategy(){this.options&&this.options.updateOn!=null&&(this.control._updateOn=this.options.updateOn)}_isStandalone(){return!this._parent||!!(this.options&&this.options.standalone)}_setUpStandalone(){ZE(this.control,this,this.callSetDisabledState),this.control.updateValueAndValidity({emitEvent:!1})}_checkForErrors(){this._checkName()}_checkName(){this.options&&this.options.name&&(this.name=this.options.name),!this._isStandalone()&&this.name}_updateValue(t){kE.then(()=>{this.control.setValue(t,{emitViewToModelChange:!1}),this._changeDetectorRef?.markForCheck()})}_updateDisabled(t){let i=t.isDisabled.currentValue,r=i!==0&&Vu(i);kE.then(()=>{r&&!this.control.disabled?this.control.disable():!r&&this.control.disabled&&this.control.enable(),this._changeDetectorRef?.markForCheck()})}_getPath(t){return this._parent?fk(t,this._parent):[t]}static \u0275fac=function(i){return new(i||n)(ft(Sa,9),ft(Ry,10),ft(VE,10),ft(BE,10),ft(Qa,8),ft(Oy,8))};static \u0275dir=xn({type:n,selectors:[["","ngModel","",3,"formControlName","",3,"formControl",""]],inputs:{name:"name",isDisabled:[0,"disabled","isDisabled"],model:[0,"ngModel","model"],options:[0,"ngModelOptions","options"]},outputs:{update:"ngModelChange"},exportAs:["ngModel"],standalone:!1,features:[Ka([Ek]),ar,Mo]})}return n})();var QE=(()=>{class n{static \u0275fac=function(i){return new(i||n)};static \u0275dir=xn({type:n,selectors:[["form",3,"ngNoForm","",3,"ngNativeValidate",""]],hostAttrs:["novalidate",""],standalone:!1})}return n})();var wk=(()=>{class n{_validator=IE;_onChange;_enabled;ngOnChanges(t){if(this.inputName in t){let i=this.normalizeInput(t[this.inputName].currentValue);this._enabled=this.enabled(i),this._validator=this._enabled?this.createValidator(i):IE,this._onChange&&this._onChange()}}validate(t){return this._validator(t)}registerOnValidatorChange(t){this._onChange=t}enabled(t){return t!=null}static \u0275fac=function(i){return new(i||n)};static \u0275dir=xn({type:n,features:[Mo]})}return n})();var Ck={provide:Ry,useExisting:bs(()=>Uy),multi:!0};var Uy=(()=>{class n extends wk{required;inputName="required";normalizeInput=Vu;createValidator=t=>tk;enabled(t){return t}static \u0275fac=(()=>{let t;return function(r){return(t||(t=bo(n)))(r||n)}})();static \u0275dir=xn({type:n,selectors:[["","required","","formControlName","",3,"type","checkbox"],["","required","","formControl","",3,"type","checkbox"],["","required","","ngModel","",3,"type","checkbox"]],hostVars:1,hostBindings:function(i,r){i&2&&dg("required",r._enabled?"":null)},inputs:{required:"required"},standalone:!1,features:[Ka([Ck]),ar]})}return n})();var Tk=(()=>{class n{static \u0275fac=function(i){return new(i||n)};static \u0275mod=Ts({type:n});static \u0275inj=Ss({})}return n})();var ew=(()=>{class n{static withConfig(t){return{ngModule:n,providers:[{provide:Oy,useValue:t.callSetDisabledState??Fy}]}}static \u0275fac=function(i){return new(i||n)};static \u0275mod=Ts({type:n});static \u0275inj=Ss({imports:[Tk]})}return n})();function Ak(n,e){n&1&&(q(0,"span"),de(1,"Envoyer le message "),Ie(2,"i",29),Y())}function Ik(n,e){n&1&&(q(0,"span"),de(1,"Envoi en cours... "),Ie(2,"i",30),Y())}function Rk(n,e){n&1&&(q(0,"div",31),Ie(1,"i",32),de(2," Message envoy\xE9 avec succ\xE8s ! Nous vous contacterons rapidement. "),Y())}function Nk(n,e){n&1&&(q(0,"div",33),Ie(1,"i",34),de(2," Une erreur s'est produite. Veuillez r\xE9essayer. "),Y())}var Ih=class n{contactInfo={name:"",email:"",message:""};isSubmitting=!1;submitSuccess=!1;submitError=!1;window;onSubmit(){this.isSubmitting=!0,this.submitSuccess=!1,this.submitError=!1,setTimeout(()=>{console.log("Formulaire soumis:",this.contactInfo),this.submitSuccess=!0,this.isSubmitting=!1,this.contactInfo={name:"",email:"",message:""},setTimeout(()=>{this.submitSuccess=!1},5e3)},1500)}openWhatsApp(){window.open("https://wa.me/221781234567?text=Bonjour%20Sama%20Nourou%20Company,%20je%20souhaite%20obtenir%20un%20devis%20pour%20vos%20services.","_blank")}callPhone(){window.location.href="tel:+221781234567"}static \u0275fac=function(t){return new(t||n)};static \u0275cmp=_n({type:n,selectors:[["app-contact"]],decls:64,vars:8,consts:[["id","contact",1,"contact","section"],[1,"container"],[1,"section-title","scroll-animate"],[1,"section-subtitle","scroll-animate"],[1,"contact-content"],[1,"contact-info","scroll-animate"],[1,"info-card"],[1,"info-icon"],[1,"fas","fa-phone-alt"],[1,"btn-call",3,"click"],[1,"fas","fa-phone"],[1,"fab","fa-whatsapp"],[1,"btn-whatsapp",3,"click"],[1,"fas","fa-envelope"],[1,"btn-email",3,"click"],[1,"fas","fa-map-marker-alt"],[1,"btn-map",3,"click"],[1,"contact-form","scroll-animate"],[3,"ngSubmit"],[1,"form-group"],["type","text","id","name","name","name","required","","placeholder","Votre nom complet",3,"ngModelChange","ngModel"],[1,"fas","fa-user"],["type","email","id","email","name","email","required","","placeholder","Votre email",3,"ngModelChange","ngModel"],["id","message","name","message","required","","rows","5","placeholder","Votre message...",3,"ngModelChange","ngModel"],[1,"fas","fa-pencil-alt"],["type","submit",1,"btn-submit",3,"disabled"],[4,"ngIf"],["class","success-message",4,"ngIf"],["class","error-message",4,"ngIf"],[1,"fas","fa-paper-plane"],[1,"fas","fa-spinner","fa-spin"],[1,"success-message"],[1,"fas","fa-check-circle"],[1,"error-message"],[1,"fas","fa-exclamation-circle"]],template:function(t,i){t&1&&(q(0,"section",0)(1,"div",1)(2,"h2",2),de(3,"Contactez-nous"),Y(),q(4,"p",3),de(5," Une question ? Un devis ? N'h\xE9sitez pas \xE0 nous contacter "),Y(),q(6,"div",4)(7,"div",5)(8,"div",6)(9,"div",7),Ie(10,"i",8),Y(),q(11,"h3"),de(12,"T\xE9l\xE9phone"),Y(),q(13,"p"),de(14,"+221 78 123 45 67"),Y(),q(15,"button",9),ht("click",function(){return i.callPhone()}),Ie(16,"i",10),de(17," Appeler "),Y()(),q(18,"div",6)(19,"div",7),Ie(20,"i",11),Y(),q(21,"h3"),de(22,"WhatsApp"),Y(),q(23,"p"),de(24,"+221 78 123 45 67"),Y(),q(25,"button",12),ht("click",function(){return i.openWhatsApp()}),Ie(26,"i",11),de(27," WhatsApp "),Y()(),q(28,"div",6)(29,"div",7),Ie(30,"i",13),Y(),q(31,"h3"),de(32,"Email"),Y(),q(33,"p"),de(34,"contact@samanourou.com"),Y(),q(35,"button",14),ht("click",function(){return i.window.location.href="mailto:contact@samanourou.com"}),Ie(36,"i",13),de(37," Envoyer un email "),Y()(),q(38,"div",6)(39,"div",7),Ie(40,"i",15),Y(),q(41,"h3"),de(42,"Adresse"),Y(),q(43,"p"),de(44,"Dakar, S\xE9n\xE9gal"),Y(),q(45,"button",16),ht("click",function(){return i.window.open("https://maps.google.com/?q=Dakar+S\xE9n\xE9gal","_blank")}),Ie(46,"i",15),de(47," Voir sur la carte "),Y()()(),q(48,"div",17)(49,"form",18),ht("ngSubmit",function(){return i.onSubmit()}),q(50,"div",19)(51,"input",20),Ja("ngModelChange",function(s){return Bu(i.contactInfo.name,s)||(i.contactInfo.name=s),s}),Y(),Ie(52,"i",21),Y(),q(53,"div",19)(54,"input",22),Ja("ngModelChange",function(s){return Bu(i.contactInfo.email,s)||(i.contactInfo.email=s),s}),Y(),Ie(55,"i",13),Y(),q(56,"div",19)(57,"textarea",23),Ja("ngModelChange",function(s){return Bu(i.contactInfo.message,s)||(i.contactInfo.message=s),s}),Y(),Ie(58,"i",24),Y(),q(59,"button",25),on(60,Ak,3,0,"span",26)(61,Ik,3,0,"span",26),Y(),on(62,Rk,3,0,"div",27)(63,Nk,3,0,"div",28),Y()()()()()),t&2&&(Pe(51),Za("ngModel",i.contactInfo.name),Pe(3),Za("ngModel",i.contactInfo.email),Pe(3),Za("ngModel",i.contactInfo.message),Pe(2),At("disabled",i.isSubmitting),Pe(),At("ngIf",!i.isSubmitting),Pe(),At("ngIf",i.isSubmitting),Pe(),At("ngIf",i.submitSuccess),Pe(),At("ngIf",i.submitError))},dependencies:[Sn,nc,ew,QE,Dh,$E,qE,Uy,ky,Ly],styles:[".contact[_ngcontent-%COMP%]{background:var(--bg-primary)}.contact-content[_ngcontent-%COMP%]{display:grid;grid-template-columns:1fr 1fr;gap:3rem;margin-top:2rem}.contact-info[_ngcontent-%COMP%]{display:grid;grid-template-columns:repeat(auto-fit,minmax(200px,1fr));gap:1.5rem}.info-card[_ngcontent-%COMP%]{background:var(--bg-secondary);padding:2rem;border-radius:15px;text-align:center;transition:var(--transition)}.info-card[_ngcontent-%COMP%]:hover{transform:translateY(-5px);box-shadow:var(--shadow-lg)}.info-icon[_ngcontent-%COMP%]{width:70px;height:70px;background:linear-gradient(135deg,var(--primary-color),var(--primary-dark));border-radius:50%;display:flex;align-items:center;justify-content:center;margin:0 auto 1rem;color:#fff;font-size:1.8rem}.info-card[_ngcontent-%COMP%]   h3[_ngcontent-%COMP%]{font-size:1.2rem;margin-bottom:.5rem;color:var(--text-primary)}.info-card[_ngcontent-%COMP%]   p[_ngcontent-%COMP%]{color:var(--text-secondary);margin-bottom:1rem}.info-card[_ngcontent-%COMP%]   button[_ngcontent-%COMP%]{width:100%;padding:8px;border:none;border-radius:8px;cursor:pointer;transition:var(--transition);font-weight:500}.btn-call[_ngcontent-%COMP%]{background:#10b981;color:#fff}.btn-whatsapp[_ngcontent-%COMP%]{background:#25d366;color:#fff}.btn-email[_ngcontent-%COMP%]{background:var(--primary-color);color:#fff}.btn-map[_ngcontent-%COMP%]{background:#ef4444;color:#fff}.info-card[_ngcontent-%COMP%]   button[_ngcontent-%COMP%]:hover{transform:scale(1.05);filter:brightness(1.1)}.contact-form[_ngcontent-%COMP%]{background:var(--bg-secondary);padding:2rem;border-radius:20px;box-shadow:var(--shadow-lg)}.form-group[_ngcontent-%COMP%]{position:relative;margin-bottom:1.5rem}.form-group[_ngcontent-%COMP%]   input[_ngcontent-%COMP%], .form-group[_ngcontent-%COMP%]   textarea[_ngcontent-%COMP%]{width:100%;padding:12px 40px 12px 15px;border:2px solid var(--border-color);border-radius:10px;background:var(--bg-primary);color:var(--text-primary);font-family:inherit;transition:var(--transition)}.form-group[_ngcontent-%COMP%]   input[_ngcontent-%COMP%]:focus, .form-group[_ngcontent-%COMP%]   textarea[_ngcontent-%COMP%]:focus{outline:none;border-color:var(--primary-color);box-shadow:0 0 0 3px #8b5cf61a}.form-group[_ngcontent-%COMP%]   i[_ngcontent-%COMP%]{position:absolute;right:15px;top:50%;transform:translateY(-50%);color:var(--text-secondary)}.form-group[_ngcontent-%COMP%]   textarea[_ngcontent-%COMP%] + i[_ngcontent-%COMP%]{top:20px;transform:none}.btn-submit[_ngcontent-%COMP%]{width:100%;padding:12px;background:linear-gradient(135deg,var(--primary-color),var(--primary-dark));color:#fff;border:none;border-radius:10px;font-weight:600;cursor:pointer;transition:var(--transition)}.btn-submit[_ngcontent-%COMP%]:hover:not(:disabled){transform:translateY(-2px);box-shadow:var(--shadow-md)}.btn-submit[_ngcontent-%COMP%]:disabled{opacity:.7;cursor:not-allowed}.success-message[_ngcontent-%COMP%]{margin-top:1rem;padding:1rem;background:#10b9811a;border:1px solid #10b981;border-radius:10px;color:#10b981;text-align:center}.error-message[_ngcontent-%COMP%]{margin-top:1rem;padding:1rem;background:#ef44441a;border:1px solid #ef4444;border-radius:10px;color:#ef4444;text-align:center}@media (max-width: 968px){.contact-content[_ngcontent-%COMP%]{grid-template-columns:1fr}.contact-info[_ngcontent-%COMP%]{grid-template-columns:repeat(auto-fit,minmax(250px,1fr))}}"]})};function Pk(n,e){if(n&1&&(q(0,"a",18),Ie(1,"i"),Y()),n&2){let t=e.$implicit;To("background",t.color),At("href",t.url,Cs),Pe(),cr(t.icon)}}function Ok(n,e){if(n&1){let t=Fi();q(0,"li")(1,"a",19),ht("click",function(){let r=pi(t).$implicit,s=lr();return mi(s.scrollTo(r.link))}),Ie(2,"i",20),de(3),Y()()}if(n&2){let t=e.$implicit;Pe(3),Do(" ",t.name," ")}}function Fk(n,e){if(n&1&&(q(0,"li")(1,"a"),Ie(2,"i",21),de(3),Y()()),n&2){let t=e.$implicit;Pe(3),Do(" ",t," ")}}var Rh=class n{currentYear=new Date().getFullYear();socialLinks=[{icon:"fab fa-facebook-f",url:"https://facebook.com",color:"#1877f2"},{icon:"fab fa-instagram",url:"https://instagram.com",color:"#e4405f"},{icon:"fab fa-twitter",url:"https://twitter.com",color:"#1da1f2"},{icon:"fab fa-linkedin-in",url:"https://linkedin.com",color:"#0077b5"},{icon:"fab fa-youtube",url:"https://youtube.com",color:"#ff0000"}];quickLinks=[{name:"Accueil",link:"accueil"},{name:"Services",link:"services"},{name:"\xC0 propos",link:"apropos"},{name:"Galerie",link:"galerie"},{name:"Contact",link:"contact"}];services=["Nettoyage moquettes","Nettoyage fauteuils","Nettoyage voitures","Traitement anti-taches","D\xE9sinfection","Protection"];scrollTo(e){let t=document.getElementById(e);t&&t.scrollIntoView({behavior:"smooth",block:"start"})}static \u0275fac=function(t){return new(t||n)};static \u0275cmp=_n({type:n,selectors:[["app-footer"]],decls:48,vars:4,consts:[[1,"footer"],[1,"container"],[1,"footer-content"],[1,"footer-section"],[1,"footer-logo"],[1,"fas","fa-broom"],[1,"social-links"],["target","_blank","class","social-link",3,"href","background",4,"ngFor","ngForOf"],[1,"footer-links"],[4,"ngFor","ngForOf"],[1,"newsletter-form"],["type","email","placeholder","Votre email"],[1,"fas","fa-paper-plane"],[1,"contact-info-footer"],[1,"fas","fa-phone"],[1,"fas","fa-envelope"],[1,"footer-bottom"],[1,"footer-bottom-links"],["target","_blank",1,"social-link",3,"href"],[3,"click"],[1,"fas","fa-chevron-right"],[1,"fas","fa-check-circle"]],template:function(t,i){t&1&&(q(0,"footer",0)(1,"div",1)(2,"div",2)(3,"div",3)(4,"div",4),Ie(5,"i",5),q(6,"span"),de(7,"Sama Nourou Company"),Y()(),q(8,"p"),de(9," Votre partenaire de confiance pour un nettoyage professionnel de qualit\xE9. Nous redonnons vie \xE0 vos surfaces avec expertise et savoir-faire. "),Y(),q(10,"div",6),on(11,Pk,2,5,"a",7),Y()(),q(12,"div",3)(13,"h3"),de(14,"Liens rapides"),Y(),q(15,"ul",8),on(16,Ok,4,1,"li",9),Y()(),q(17,"div",3)(18,"h3"),de(19,"Nos services"),Y(),q(20,"ul",8),on(21,Fk,4,1,"li",9),Y()(),q(22,"div",3)(23,"h3"),de(24,"Newsletter"),Y(),q(25,"p"),de(26,"Recevez nos offres sp\xE9ciales et actualit\xE9s"),Y(),q(27,"div",10),Ie(28,"input",11),q(29,"button"),Ie(30,"i",12),Y()(),q(31,"div",13)(32,"p"),Ie(33,"i",14),de(34," +221 78 123 45 67 "),Y(),q(35,"p"),Ie(36,"i",15),de(37," contact@samanourou.com "),Y()()()(),q(38,"div",16)(39,"p"),de(40),Y(),q(41,"div",17)(42,"a"),de(43,"Mentions l\xE9gales"),Y(),q(44,"a"),de(45,"Politique de confidentialit\xE9"),Y(),q(46,"a"),de(47,"CGV"),Y()()()()()),t&2&&(Pe(11),At("ngForOf",i.socialLinks),Pe(5),At("ngForOf",i.quickLinks),Pe(5),At("ngForOf",i.services),Pe(19),Do("\xA9 ",i.currentYear," Sama Nourou Company. Tous droits r\xE9serv\xE9s."))},dependencies:[Sn,kr],styles:['.footer[_ngcontent-%COMP%]{background:var(--bg-dark);color:#fff;padding-top:3rem;position:relative;overflow:hidden}.footer[_ngcontent-%COMP%]:before{content:"";position:absolute;top:0;left:0;right:0;height:4px;background:linear-gradient(90deg,var(--primary-color),var(--primary-light))}.footer-content[_ngcontent-%COMP%]{display:grid;grid-template-columns:repeat(auto-fit,minmax(250px,1fr));gap:2rem;margin-bottom:2rem}.footer-logo[_ngcontent-%COMP%]{display:flex;align-items:center;gap:10px;font-size:1.5rem;font-weight:700;margin-bottom:1rem}.footer-logo[_ngcontent-%COMP%]   i[_ngcontent-%COMP%]{color:var(--primary-color);font-size:1.8rem}.footer-logo[_ngcontent-%COMP%]   span[_ngcontent-%COMP%]{background:linear-gradient(135deg,var(--primary-color),var(--primary-light));-webkit-background-clip:text;background-clip:text;color:transparent}.footer-section[_ngcontent-%COMP%]   p[_ngcontent-%COMP%]{color:#ffffffb3;line-height:1.6;margin-bottom:1rem}.social-links[_ngcontent-%COMP%]{display:flex;gap:1rem;margin-top:1rem}.social-link[_ngcontent-%COMP%]{width:40px;height:40px;border-radius:50%;display:flex;align-items:center;justify-content:center;color:#fff;transition:var(--transition);text-decoration:none}.social-link[_ngcontent-%COMP%]:hover{transform:translateY(-3px);filter:brightness(1.1)}.footer-section[_ngcontent-%COMP%]   h3[_ngcontent-%COMP%]{font-size:1.2rem;margin-bottom:1rem;position:relative;display:inline-block}.footer-section[_ngcontent-%COMP%]   h3[_ngcontent-%COMP%]:after{content:"";position:absolute;bottom:-5px;left:0;width:50px;height:2px;background:var(--primary-color)}.footer-links[_ngcontent-%COMP%]{list-style:none}.footer-links[_ngcontent-%COMP%]   li[_ngcontent-%COMP%]{margin-bottom:.75rem}.footer-links[_ngcontent-%COMP%]   a[_ngcontent-%COMP%]{color:#ffffffb3;text-decoration:none;transition:var(--transition);cursor:pointer;display:inline-flex;align-items:center;gap:8px}.footer-links[_ngcontent-%COMP%]   a[_ngcontent-%COMP%]:hover{color:var(--primary-color);transform:translate(5px)}.footer-links[_ngcontent-%COMP%]   a[_ngcontent-%COMP%]   i[_ngcontent-%COMP%]{font-size:.8rem}.newsletter-form[_ngcontent-%COMP%]{display:flex;gap:10px;margin-top:1rem}.newsletter-form[_ngcontent-%COMP%]   input[_ngcontent-%COMP%]{flex:1;padding:10px;border:none;border-radius:8px;background:#ffffff1a;color:#fff}.newsletter-form[_ngcontent-%COMP%]   input[_ngcontent-%COMP%]::placeholder{color:#ffffff80}.newsletter-form[_ngcontent-%COMP%]   button[_ngcontent-%COMP%]{width:40px;height:40px;border:none;border-radius:8px;background:var(--primary-color);color:#fff;cursor:pointer;transition:var(--transition)}.newsletter-form[_ngcontent-%COMP%]   button[_ngcontent-%COMP%]:hover{background:var(--primary-dark);transform:scale(1.05)}.contact-info-footer[_ngcontent-%COMP%]{margin-top:1rem}.contact-info-footer[_ngcontent-%COMP%]   p[_ngcontent-%COMP%]{display:flex;align-items:center;gap:10px;margin-bottom:.5rem}.contact-info-footer[_ngcontent-%COMP%]   i[_ngcontent-%COMP%]{color:var(--primary-color);width:20px}.footer-bottom[_ngcontent-%COMP%]{border-top:1px solid rgba(255,255,255,.1);padding:2rem 0;display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:1rem}.footer-bottom[_ngcontent-%COMP%]   p[_ngcontent-%COMP%]{color:#fff9}.footer-bottom-links[_ngcontent-%COMP%]{display:flex;gap:1.5rem}.footer-bottom-links[_ngcontent-%COMP%]   a[_ngcontent-%COMP%]{color:#fff9;text-decoration:none;cursor:pointer;transition:var(--transition)}.footer-bottom-links[_ngcontent-%COMP%]   a[_ngcontent-%COMP%]:hover{color:var(--primary-color)}@media (max-width: 768px){.footer-bottom[_ngcontent-%COMP%]{flex-direction:column;text-align:center}.footer-bottom-links[_ngcontent-%COMP%]{justify-content:center}}']})};var Nh=class n{constructor(e){this.renderer=e}title="sama-nourou-company";isDarkMode=!1;ngOnInit(){let e=window.matchMedia("(prefers-color-scheme: dark)").matches;this.isDarkMode=e,this.updateTheme(),this.initScrollAnimations()}onWindowScroll(){this.initScrollAnimations()}initScrollAnimations(){document.querySelectorAll(".scroll-animate").forEach(t=>{t.getBoundingClientRect().top<window.innerHeight-100&&t.classList.add("animated")})}toggleDarkMode(){this.isDarkMode=!this.isDarkMode,this.updateTheme()}updateTheme(){this.isDarkMode?this.renderer.setAttribute(document.documentElement,"data-theme","dark"):this.renderer.setAttribute(document.documentElement,"data-theme","light")}static \u0275fac=function(t){return new(t||n)(ft(wo))};static \u0275cmp=_n({type:n,selectors:[["app-root"]],hostBindings:function(t,i){t&1&&ht("scroll",function(){return i.onWindowScroll()},!1,Ou)},decls:8,vars:1,consts:[[1,"app-container"],[3,"toggleDarkMode","isDarkMode"]],template:function(t,i){t&1&&(q(0,"div",0)(1,"app-header",1),ht("toggleDarkMode",function(){return i.toggleDarkMode()}),Y(),q(2,"main"),Ie(3,"app-hero")(4,"app-services")(5,"app-about")(6,"app-contact"),Y(),Ie(7,"app-footer"),Y()),t&2&&(Pe(),At("isDarkMode",i.isDarkMode))},dependencies:[Sn,vd,yh,_h,xh,Ih,Rh],styles:[".app-container[_ngcontent-%COMP%]{overflow-x:hidden}main[_ngcontent-%COMP%]{position:relative;z-index:1}.scroll-animate[_ngcontent-%COMP%]{opacity:0;transform:translateY(30px);transition:all .8s ease}.scroll-animate.animated[_ngcontent-%COMP%]{opacity:1;transform:translateY(0)}"]})};wg(Nh,qb).catch(n=>console.error(n));
