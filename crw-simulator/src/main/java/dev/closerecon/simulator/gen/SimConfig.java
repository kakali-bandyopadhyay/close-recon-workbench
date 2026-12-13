package dev.closerecon.simulator.gen;

/** Default feed volumes and optional labelled injection switch. */
public record SimConfig(int positionsPerSide,int tradeAllocationsPerSide,int cashMovementsPerSide,int cashBalancesPerSide,boolean injectionsEnabled) {
    public SimConfig { if(positionsPerSide<1||tradeAllocationsPerSide<1||cashMovementsPerSide<1||cashBalancesPerSide<1)throw new IllegalArgumentException("volumes must be positive"); }
    public static SimConfig defaults(){return new SimConfig(200,150,150,20,true);}
    public SimConfig withoutInjections(){return new SimConfig(positionsPerSide,tradeAllocationsPerSide,cashMovementsPerSide,cashBalancesPerSide,false);}
}
