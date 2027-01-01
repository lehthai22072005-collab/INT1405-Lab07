import threading
import time
if __package__:
    from .core import Engine,Worker,Cluster,LabError,integer
else:
    from core import Engine,Worker,Cluster,LabError,integer


def covers(a,b):return all(x>=y for x,y in zip(a,b))
def merge(a,b):return [max(x,y) for x,y in zip(a,b)]


class Replica(Worker):
    def __init__(self,*args,**kwargs):
        super().__init__(*args,**kwargs);self.vector=[0,0,0];self.ops=[];self.records={};self.auto=False;self.delay=1

    def state(self):return dict(vector=list(self.vector),records=dict(self.records),operations=list(self.ops),auto_replication=self.auto,delay_ms=int(self.delay*1000))

    def apply(self,ops):
        with self.lock:
            known={x['seq'] for x in self.ops}
            for op in sorted(ops,key=lambda x:x['seq']):
                if op['seq'] in known:continue
                origin=op['origin']
                if op['counter']!=self.vector[origin]+1 or not covers(self.vector,op['dependencies']):continue
                self.vector[origin]=op['counter'];self.ops.append(op);known.add(op['seq'])
                old=self.records.get(op['key'])
                if old is None or op['seq']>old['seq']:self.records[op['key']]=dict(value=op['value'],seq=op['seq'])
                self.event('APPLY',f"Áp dụng W{op['seq']}; V={self.vector}")
            return list(self.vector)

    def background(self):
        while True:
            time.sleep(.5)
            if not self.auto:continue
            time.sleep(self.delay)
            if not self.auto:continue
            with self.lock:ops=list(self.ops)
            for peer in self.peers:
                if peer==self.actor:continue
                try:self.call(peer,'IMPORT',operations=ops)
                except LabError:pass

    def handle(self,op,data):
        if op=='CONFIG':
            self.auto=bool(data.get('enabled'));self.delay=data.get('delay_ms',1000)/1000
            return dict(enabled=self.auto)
        if op=='EXPORT':
            with self.lock:return dict(operations=list(self.ops),vector=list(self.vector))
        if op=='IMPORT':return dict(vector=self.apply(data['operations']))
        if op=='WRITE':
            with self.lock:
                origin=int(self.actor[1:])-1
                operation=dict(seq=data['seq'],origin=origin,counter=self.vector[origin]+1,dependencies=list(self.vector),key=data['key'],value=data['value'])
                self.apply([operation]);self.event('WRITE',f"W{operation['seq']}: {data['key']}={data['value']}")
                return dict(vector=list(self.vector),operation=operation)
        if op=='READ':
            with self.lock:return dict(vector=list(self.vector),value=self.records.get(data['key'],{}).get('value'))
        raise LabError('Operation không hợp lệ.')


class Lab(Engine):
    config=dict(number=7,title='Client-Centric Session Proxy',subtitle='Proxy · 3 replica TCP · Session vectors',port=5107,
        scenarios=[['demo_ryw','01 · Read-your-writes'],['demo_mr','02 · Monotonic reads'],['sync','03 · Đồng bộ replica']],
        fields=[dict(name='node',label='Replica đích',type='select',options=['S1','S2','S3']),dict(name='key',label='Key',type='text',value='name'),dict(name='value',label='Giá trị ghi',type='text',value='Alice'),dict(name='delay_ms',label='Trễ nhân bản (ms)',type='number',value=1000,min=0,max=3000)],
        actions=[['start','Khởi động'],['write','Ghi qua proxy'],['read','Đọc có bảo đảm'],['raw','Đọc bỏ bảo đảm'],['auto','Bật/tắt nhân bản'],['reset','Reset']],
        note='Proxy giữ V_read và V_write. Khi replica chưa bao phủ lịch sử phiên, proxy lấy write set từ replica khác trước khi phục vụ đọc.')

    def __init__(self):super().__init__();self.reset()
    def reset(self):
        self.close();self.cluster=Cluster(Replica,['S1','S2','S3']);self.read_vector=[0,0,0];self.write_vector=[0,0,0];self.sequence=0;self.auto=False;self.events.clear();self.links=[]
    def synchronize(self,target,required):
        vector=self.cluster.call(target,'EXPORT')['vector']
        if covers(vector,required):return vector
        self.event('PROXY_STALL',f'{target} V={vector} thiếu yêu cầu {required}; lấy write set')
        operations=[]
        for peer in self.cluster.actors:
            try:
                operations+=self.cluster.call(peer,'EXPORT')['operations']
                if peer!=target:self.links.append(dict(source=peer,target=target,label='write set'))
            except LabError:pass
        unique={op['seq']:op for op in operations}
        vector=self.cluster.call(target,'IMPORT',operations=list(unique.values()))['vector']
        if not covers(vector,required):raise LabError('Chưa lấy đủ write set; proxy chặn đọc, không trả dữ liệu cũ.')
        self.event('PROXY_READY',f'{target} đã bao phủ {required}: V={vector}')
        return vector
    def store_write(self,node,key,value):
        self.sequence+=1
        return self.cluster.call(node,'WRITE',seq=self.sequence,key=key,value=value)

    def write(self,node,key,value):
        self.synchronize(node,merge(self.read_vector,self.write_vector))
        result=self.store_write(node,key,value)
        self.write_vector=merge(self.write_vector,result['vector']);return result
    def read(self,node,key,enforce=True):
        before_read=list(self.read_vector);before_write=list(self.write_vector);self.links=[]
        if enforce:self.synchronize(node,merge(before_read,before_write))
        result=self.cluster.call(node,'READ',key=key)
        result.update(monotonic_reads=covers(result['vector'],before_read),read_your_writes=covers(result['vector'],before_write),enforced=enforce,replica=node)
        self.read_vector=merge(self.read_vector,result['vector'])
        self.event('READ',f"{node} trả {result['value']}; MR={result['monotonic_reads']}, RYW={result['read_your_writes']}")
        return result
    def action(self,action,data):
        if action=='reset':self.reset();return dict(message='Đã reset session và replica.')
        if action=='start':self.cluster.start_all();return dict(message='3 replica sẵn sàng, nhân bản đang tạm dừng để quan sát lệch dữ liệu.')
        if action in ['demo_ryw','demo_mr']:
            self.reset();self.cluster.start_all()
            target='S2' if action=='demo_ryw' else 'S3'
            if action=='demo_ryw':
                self.write('S1','name','Alice')
            else:
                self.store_write('S1','name','Alice')
                self.event('OTHER_CLIENT_WRITE','Phiên khác ghi Alice lên S1; V_write của phiên đọc vẫn bằng 0.')
                self.read('S1','name')
            raw=self.read(target,'name',False);safe=self.read(target,'name',True)
            return dict(message='So sánh đọc trực tiếp và đọc qua proxy.',without_guarantee=raw,with_guarantee=safe)
        if action=='sync':
            exports=[self.cluster.call(p,'EXPORT') for p in self.cluster.actors if self.cluster.online(p)]
            required=[max((e['vector'][i] for e in exports),default=0) for i in range(3)]
            for p in self.cluster.actors:
                if self.cluster.online(p):self.synchronize(p,required)
            return dict(message='Đã đồng bộ các replica online.',vector=required)
        if action=='auto':
            self.auto=not self.auto;delay=integer(data,'delay_ms',1000,high=3000)
            for p in self.cluster.actors:self.cluster.call(p,'CONFIG',enabled=self.auto,delay_ms=delay)
            return dict(auto_replication=self.auto,delay_ms=delay)
        node=self.check_actor(data.get('node','S1'));key=data.get('key','name')
        if not isinstance(key,str) or not 1<=len(key)<=60:raise LabError('Key phải có 1–60 ký tự.')
        if action=='write':
            value=data.get('value','Alice')
            if not isinstance(value,str) or len(value)>500:raise LabError('Giá trị tối đa 500 ký tự.')
            return self.write(node,key,value)
        if action in ['read','raw']:return self.read(node,key,action=='read')
        raise LabError('Thao tác không hợp lệ.')
    def snapshot(self):
        result=super().snapshot();result['session']=dict(V_read=self.read_vector,V_write=self.write_vector,auto_replication=self.auto)
        return result
