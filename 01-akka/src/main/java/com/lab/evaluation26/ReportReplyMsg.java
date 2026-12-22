package com.lab.evaluation26;

public class ReportReplyMsg {
    private final boolean reset;
    private final int count;
    private final int sum;


    public ReportReplyMsg(boolean reset, int count, int sum) {
        this.reset = reset;
        this.count = count;
        this.sum = sum;
    }


    public int getSum() {
        return sum;
    }


    public int getCount() {
        return count;
    }

    public boolean isReset() {
        return reset;
    }

    @Override
    public String toString() { return "ReportReplyMsg(reset=" + reset + ", count=" + count + ", sum=" + sum + ")"; }
}
