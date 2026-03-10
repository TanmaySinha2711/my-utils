namespace Utils.EncryptionUtil;

public class EncryptionException : Exception
{
    public EncryptionException(string message) : base(message)
    {
    }

    public EncryptionException(string message, Exception inner) : base(message, inner)
    {
    }
}