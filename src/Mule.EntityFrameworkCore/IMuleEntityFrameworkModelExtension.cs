namespace Mule.EntityFrameworkCore;

using Microsoft.EntityFrameworkCore;

public interface IMuleEntityFrameworkModelExtension
{
    void ConfigureModel(ModelBuilder modelBuilder);
}
