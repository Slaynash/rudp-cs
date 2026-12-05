namespace rudpLib.utils;
public sealed class NetUtils
{
    public static bool SequenceGreaterThan(short s1, short s2)
    {
        return ((s1 > s2) && (s1 - s2 <= 32768)) ||
                ((s1 < s2) && (s2 - s1 > 32768));
    }

    public static long GetTimeMilliseconds()
    {
        return DateTime.Now.Ticks / TimeSpan.TicksPerMillisecond;
    }
}
