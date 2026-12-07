namespace rudpLib.utils;
public sealed class NetUtils
{
    public static bool SequenceGreaterThan(short s1, short s2)
    {
        return ((s1 > s2) && (s1 - s2 <= 0x8000)) ||
                ((s1 < s2) && (s2 - s1 > 0x8000));
    }

    public static long GetTimeMilliseconds()
    {
        return DateTime.Now.Ticks / TimeSpan.TicksPerMillisecond;
    }
}
