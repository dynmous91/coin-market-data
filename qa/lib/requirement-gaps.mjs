// Unmapped official requirements must be visible, not silently treated as passed.
import { createHash } from 'node:crypto';
import { existsSync, mkdirSync, rmSync, writeFileSync } from 'node:fs';
import { readRequirements, readScenarios } from './scenarios.mjs';
export function publishRequirementGaps(destination) {
  const covered = new Set([...readScenarios().values(), ...readScenarios({performance:true}).values()].flatMap(s=>s.covers));
  const missing = [...readRequirements()].filter(([id])=>!covered.has(id));
  const fingerprint = createHash('sha256').update(JSON.stringify(missing)).digest('hex').slice(0,16);
  const marker = destination+'/'+fingerprint;
  if (existsSync(marker)) return;
  rmSync(destination,{recursive:true,force:true});
  mkdirSync(destination,{recursive:true});
  for (const [id,title] of missing) {
    const uuid = 'coverage-gap-'+id;
    const detail = id === 'AC-16'
      ? 'PLAN-03: production backup/restore is not implemented. Restore to empty database; compare counts, hashes and daily closes. RPO ≤5 min and RTO ≤4 h are proposed. No test was executed.'
      : 'No automated scenario is mapped. No test was executed.';
    writeFileSync(destination+'/'+uuid+'-result.json',JSON.stringify({
      uuid,historyId:uuid,testCaseId:uuid,name:id+' | Coverage gap — not executed',fullName:uuid,
      status:'skipped',stage:'finished',description:'**Requirement:** '+title+'\n\n**Actual:** '+detail,
      labels:[{name:'parentSuite',value:'5. Pending acceptance'},{name:'suite',value:'Uncovered requirements'},{name:'layer',value:'planned'},{name:'story',value:title},{name:'severity',value:'critical'}],
      statusDetails:{message:'Not executed: requirement coverage gap'},
    }));
  }
  writeFileSync(marker,'');
}
