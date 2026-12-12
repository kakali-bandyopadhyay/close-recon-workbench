package dev.closerecon.core.model;

import java.util.Set;
import java.util.UUID;

/** Shared feed-envelope rules, including checks that depend on a known batch manifest. */
public final class EnvelopeRules {
    private static final Set<String> ACTIONS=Set.of("ADD","REPLACE","CANCEL");
    private EnvelopeRules() { }
    public static boolean validAction(String action,UUID corrects){
        if(action==null)return corrects==null;
        if(!ACTIONS.contains(action))return false;
        return "ADD".equals(action)?corrects==null:corrects!=null;
    }
    public static boolean validForBatch(String action,UUID corrects,String batchKind,int batchSequence){
        if(batchKind==null||batchSequence<1||!Set.of("BASE","CORRECTION").contains(batchKind))return false;
        if((batchSequence==1)!="BASE".equals(batchKind))return false;
        if("BASE".equals(batchKind))return action==null&&corrects==null;
        return action!=null&&validAction(action,corrects);
    }
}
