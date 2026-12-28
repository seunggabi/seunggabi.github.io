// Consolidate post tags: merge synonyms into a parent tag, drop tags used by fewer than MIN posts, cap at MAX per post.
// Usage: node retag.js [--write]   (run from repo root)
const fs=require('fs');const dir='_posts';const MIN=4,MAX=7;const write=process.argv.includes('--write');
const G={
 spark:'spark-sql pyspark spark-streaming structured-streaming aqe catalyst tungsten whole-stage-codegen dag-scheduler broadcast-join dynamic-allocation data-skew udf pandas-udf scala',
 kafka:'msk aws-msk kafka-streams consumer-group consumer-lag kraft isr offset rebalance log-segment log-compaction tiered-storage high-watermark share-group idempotence transactions',
 'kafka-connect':'msk-connect',
 flink:'flink-sql flink-cdc savepoint state-backend broadcast-state',
 hive:'hive-metastore metastore serde',
 s3:'s3-tables s3a s3-express object-storage multipart-upload conditional-writes output-committer',
 aws:'emr aws-glue aws-cli cloudwatch sns lambda sqs lake-formation dynamodb kinesis alb',
 mysql:'innodb mariadb4j',
 'data-modeling':'kimball scd star-schema dimensional-modeling normalization data-warehouse',
 'data-quality':'great-expectations data-observability write-audit-publish anomaly-detection reconciliation deduplication',
 streaming:'exactly-once late-data backpressure realtime sessionization',
 partitioning:'partition partition-pruning bucketing',
 compaction:'small-files',
 ci:'github-actions jenkins flaky-test pytest testing',
 frontend:'react typescript javascript vue antd css tanstack-query echarts',
 python:'django django-rest-framework flask fastapi celery sqlalchemy pandas boto3 uwsgi',
 java:'spring-boot spring jpa hibernate',
 'claude-code':'oh-my-claudecode skill statusline ccusage',
 'ai-agents':'mcp',
 lakehouse:'delta-lake hudi paimon catalog rest-catalog',
 sql:'window-functions window-function join explain query-plan index covering-index',
 'data-governance':'access-control lineage pii gdpr data-deletion crypto-shredding datahub openlineage data-catalog metadata rbac row-level-security privacy audit-log',
 hdfs:'namenode mapreduce erasure-coding',
 hbase:'memstore regionserver row-key hotspotting bulk-load',
 monitoring:'logging opentelemetry loki cloudwatch',
 kubernetes:'helm statefulset cronjob',
 automation:'cron crontab launchd',
 idempotency:'backfill reprocessing incremental incremental-load',
 cache:'caching cache-invalidation',
 'schema-evolution':'avro schema-registry protobuf',
 jetbrains:'intellij',
 tls:'lets-encrypt certbot acme-dns',
};
const map={};for(const[k,v]of Object.entries(G))for(const t of v.split(' '))if(!map[t])map[t]=k;
const files=fs.readdirSync(dir).filter(f=>f.endsWith('.md'));
const posts=files.map(f=>{const s=fs.readFileSync(dir+'/'+f,'utf8');const m=s.match(/^tags:[ \t]*\[(.*)\][ \t]*$/m);
  const old=m[1].split(',').map(x=>x.trim().replace(/^["']|["']$/g,'')).filter(Boolean);
  const merged=[];for(const t of old){const n=map[t]||t;if(!merged.includes(n))merged.push(n);}
  return{f,s,line:m[0],old,merged};});
const cnt={};for(const p of posts)for(const t of p.merged)cnt[t]=(cnt[t]||0)+1;
const EXEMPT=new Set(['hbase','kubernetes','tls']); // small but each is the whole subject of its posts
let keep=new Set(Object.keys(cnt).filter(t=>cnt[t]>=MIN||EXEMPT.has(t)));
const FALLBACK={'2026-11-20-google-drive-cannot-set-expiration.md':['automation'],'2026-11-20-opening-this-blog.md':['essay']};
function pass(){
empty=[];final={};
for(const p of posts){let t=p.merged.filter(x=>keep.has(x));
  if(t.length>MAX){ // drop the most common (least specific) non-type tags first, keep original order
    const type=new Set(['concept','essay','system-design','open-source']);
    const drop=t.filter(x=>!type.has(x)).sort((a,b)=>cnt[a]-cnt[b]);
    while(t.length>MAX&&drop.length){const d=drop.pop();/* pop = most common */ t=t.filter(x=>x!==d);}
  }
  if(!t.length&&FALLBACK[p.f])t=FALLBACK[p.f];p.next=t;if(!t.length)empty.push(p.f+' <- '+p.old.join(','));for(const x of t)final[x]=(final[x]||0)+1;
}
}
let empty,final,changed=0;
for(;;){pass();const low=Object.keys(final).filter(t=>final[t]<MIN&&!EXEMPT.has(t));if(!low.length)break;low.forEach(t=>keep.delete(t));}
for(const p of posts){const nl='tags: ['+p.next.join(', ')+']';if(nl!==p.line){changed++;if(write)fs.writeFileSync(dir+'/'+p.f,p.s.replace(p.line,()=>nl));}}
const e=Object.entries(final).sort((a,b)=>b[1]-a[1]);
console.log('posts',posts.length,'changed',changed,'tags before',new Set(posts.flatMap(p=>p.old)).size,'after',e.length);
console.log(e.map(x=>x[0]+':'+x[1]).join(' '));
console.log('EMPTY',empty.length);empty.forEach(x=>console.log(' ',x));
const one=posts.filter(p=>p.next.length===1).map(p=>p.f+' ['+p.next+'] <- '+p.old.join(','));console.log('ONE-TAG',one.length);one.slice(0,40).forEach(x=>console.log(' ',x));
