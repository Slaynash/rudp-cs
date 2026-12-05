using System;
using System.Collections.Generic;
using System.Linq;
using System.Runtime.InteropServices;
using System.Text;

namespace rudpLib.utils
{
    public sealed class NetUtils
    {

        [StructLayout(LayoutKind.Explicit)]
        private struct ConverterHelperDouble
        {
            [FieldOffset(0)]
            public ulong Aulong;

            [FieldOffset(0)]
            public long Along;

            [FieldOffset(0)]
            public double Adouble;
        }

        [StructLayout(LayoutKind.Explicit)]
        private struct ConverterHelperFloat
        {
            [FieldOffset(0)]
            public int Aint;

            [FieldOffset(0)]
            public float Afloat;
        }

        public static short AsShort(byte[] buffer)
        {
            return AsShort(buffer, 0);
        }

        public static short AsShort(byte[] buffer, int offset)
        {
            return (short)(
                      ((buffer[offset + 0] & 0xFF) << 8)
                    | ((buffer[offset + 1] & 0xFF) << 0)
            );
        }

        public static int AsInt(byte[] buffer)
        {
            return AsInt(buffer, 0);
        }

        public static int AsInt(byte[] buffer, int offset)
        {
            return ((buffer[offset + 0] & 0xFF) << 24)
                    | ((buffer[offset + 1] & 0xFF) << 16)
                    | ((buffer[offset + 2] & 0xFF) << 8)
                    | ((buffer[offset + 3] & 0xFF) << 0);
        }

        public static long AsLong(byte[] buffer)
        {
            return AsLong(buffer, 0);
        }

        public static long AsLong(byte[] buffer, int offset)
        {
            return ((long)(buffer[offset + 0] & 0xFF) << 56)
                    | ((long)(buffer[offset + 1] & 0xFF) << 48)
                    | ((long)(buffer[offset + 2] & 0xFF) << 40)
                    | ((long)(buffer[offset + 3] & 0xFF) << 32)
                    | ((long)(buffer[offset + 4] & 0xFF) << 24)
                    | ((long)(buffer[offset + 5] & 0xFF) << 16)
                    | ((long)(buffer[offset + 6] & 0xFF) << 8)
                    | ((long)(buffer[offset + 7] & 0xFF) << 0);
        }

        public static float AsFloat(byte[] buffer)
        {
            return AsFloat(buffer, 0);
        }

        public static float AsFloat(byte[] buffer, int offset)
        {
            ConverterHelperFloat ch = new ConverterHelperFloat { Aint = AsInt(buffer, offset) };
            return ch.Afloat;
            //return BitConverter.ToSingle(buffer, offset);
            /*
            return Float.intBitsToFloat(
                      ((buffer[offset + 0] & 0xFF) << 24)
                    | ((buffer[offset + 1] & 0xFF) << 16)
                    | ((buffer[offset + 2] & 0xFF) << 8)
                    | ((buffer[offset + 3] & 0xFF) << 0)
            );
            */
        }

        public static double AsDouble(byte[] buffer)
        {
            return AsDouble(buffer, 0);
        }

        public static double AsDouble(byte[] buffer, int offset)
        {
            ConverterHelperDouble ch = new ConverterHelperDouble { Along = AsLong(buffer, offset) };
            return ch.Adouble;
            /*
            return BitConverter.Int64BitsToDouble(
                      ((long)(buffer[offset + 0] & 0xFF) << 56)
                    | ((long)(buffer[offset + 1] & 0xFF) << 48)
                    | ((long)(buffer[offset + 2] & 0xFF) << 40)
                    | ((long)(buffer[offset + 3] & 0xFF) << 32)
                    | ((long)(buffer[offset + 4] & 0xFF) << 24)
                    | ((long)(buffer[offset + 5] & 0xFF) << 16)
                    | ((long)(buffer[offset + 6] & 0xFF) << 8)
                    | ((long)(buffer[offset + 7] & 0xFF) << 0)
            );
            */
        }

        /* Writers */
        public static void WriteBytes(byte[] buffer, int offset, short num)
        {
            buffer[offset] = (byte)(num >> 8);
            buffer[offset + 1] = (byte)(num >> 0);
        }

        public static void WriteBytes(byte[] buffer, int offset, int num)
        {
            buffer[offset] = (byte)(num >> 24);
            buffer[offset + 1] = (byte)(num >> 16);
            buffer[offset + 2] = (byte)(num >> 8);
            buffer[offset + 3] = (byte)(num >> 0);
        }

        public static void WriteBytes(byte[] buffer, int offset, long num)
        {
            buffer[offset] = (byte)(num >> 56);
            buffer[offset + 1] = (byte)(num >> 48);
            buffer[offset + 2] = (byte)(num >> 40);
            buffer[offset + 3] = (byte)(num >> 32);
            buffer[offset + 4] = (byte)(num >> 24);
            buffer[offset + 5] = (byte)(num >> 16);
            buffer[offset + 6] = (byte)(num >> 8);
            buffer[offset + 7] = (byte)(num >> 0);
        }

        public static void WriteBytes(byte[] buffer, int offset, ulong num)
        {
            buffer[offset] = (byte)(num >> 56);
            buffer[offset + 1] = (byte)(num >> 48);
            buffer[offset + 2] = (byte)(num >> 40);
            buffer[offset + 3] = (byte)(num >> 32);
            buffer[offset + 4] = (byte)(num >> 24);
            buffer[offset + 5] = (byte)(num >> 16);
            buffer[offset + 6] = (byte)(num >> 8);
            buffer[offset + 7] = (byte)(num >> 0);
        }


        public static void WriteBytes(byte[] buffer, int offset, float num)
        {
            ConverterHelperFloat ch = new ConverterHelperFloat { Afloat = num };
            WriteBytes(buffer, offset, ch.Aint);
            /*
            int i = Float.floatToIntBits(num);
            buffer[offset] = (byte)(i >> 24);
            buffer[offset + 1] = (byte)(i >> 16);
            buffer[offset + 2] = (byte)(i >> 8);
            buffer[offset + 3] = (byte)(i >> 0);
            */
        }

        public static void WriteBytes(byte[] buffer, int offset, double num)
        {
            ConverterHelperDouble ch = new ConverterHelperDouble { Adouble = num };
            WriteBytes(buffer, offset, ch.Aulong);
            /*
            long l = Double.doubleToLongBits(num);
            buffer[offset] = (byte)(l >> 56);
            buffer[offset + 1] = (byte)(l >> 48);
            buffer[offset + 2] = (byte)(l >> 40);
            buffer[offset + 3] = (byte)(l >> 32);
            buffer[offset + 4] = (byte)(l >> 24);
            buffer[offset + 5] = (byte)(l >> 16);
            buffer[offset + 6] = (byte)(l >> 8);
            buffer[offset + 7] = (byte)(l >> 0);
            */
        }

        /* Truncators */
        /*
        public static String TruncateString(String str, int max)
        {
            if (str.Length <= max) return str;
            return str.Substring(0, max); //Truncate rightmost chars
        }

        public static int truncateToInt(long num)
        {
            String s1 = num + "";
            return Integer.parseInt(s1.Substring(Math.Max(s1.Length - 9, 0)));
            //Evil digit truncator from long to int.
            //Might be a little bit slow, but there is no way to do it as we know
        }

        
        public static InetAddress GetInternetAdress(String host)
        {
            try
            {
                return InetAddress.getByName(host);
            }
            catch (UnknownHostException e)
            {
                return null;
            }
        }
        */
        public static String AsHexString(byte[] source)
        {
            if (source.Length == 0) return "";
            StringBuilder sb = new StringBuilder("0x");

            for (int i = 0; i < source.Length; i++)
            {
                sb.AppendFormat("%02X", source[i]);
                if (i != source.Length - 1) sb.Append("_");
            }

            return sb.ToString().Trim();
        }
        /*
        public static String AsHexString(long num)
        {
            String hex = String.Format("%016X", num);
            StringBuilder sb = new StringBuilder("0x");

            for (int i = 0; i < hex.Length - 4; i += 4)
            {
                sb.Append(hex.Substring(i, i + 4) + "_");
            }
            sb.Append(hex.Substring(12, 16));

            return sb.ToString();
        }
        */
        public static String AsHexString(int num)
        {
            String hex = String.Format("%08X", num);
            StringBuilder sb = new StringBuilder("0x");

            for (int i = 0; i < hex.Length - 4; i += 4)
            {
                sb.Append(hex.Substring(i, i + 4) + "_");
            }
            sb.Append(hex.Substring(4, 8));

            return sb.ToString();
        }
        /*
        public static String asBinString(byte[] source)
        {
            if (source.length == 0) return "";
            StringBuilder sb = new StringBuilder("0b");

            for (int i = 0; i < source.length; i++)
            {
                sb.append(String.format("%8s", Integer.toBinaryString(source[i])));
                if (i != source.length - 1) sb.append("_");
            }

            return sb.toString().trim().replace(" ", "0");
        }
        */
        public static byte[] getPacketPayloadFromRaw(byte[] rawpacket)
        {
            byte[] packetData = new byte[rawpacket.Length - 3];
            Array.Copy(rawpacket, 3, packetData, 0, packetData.Length);
            return packetData;
        }

        /* Hacky-wack Methods */
        public static bool SequenceGreaterThan(short s1, short s2)
        {
            return ((s1 > s2) && (s1 - s2 <= 32768)) ||
                   ((s1 < s2) && (s2 - s1 > 32768));
        }

        public static byte ByteIncrement(byte num)
        {
            if (num == Byte.MaxValue) return Byte.MinValue;
            return (byte)(num + 1);
        }

        public static short ShortIncrement(short num)
        {
            if (num == Int16.MaxValue) return Int16.MinValue;
            return (short)(num + 1);
        }

        public static long GetTimeMilliseconds()
        {
            return DateTime.Now.Ticks / TimeSpan.TicksPerMillisecond;
        }
    }
}
