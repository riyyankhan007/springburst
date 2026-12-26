package io.github.riyyankhan007.springburst.examples.catalogue;
import jakarta.persistence.*;
@Entity @Table(name="products")
public class Product {
    @Id public Long id;
    public String tenant;
    public String name;
    public long priceCents;
    public Product() {}
    public Product(Long id,String tenant,String name,long priceCents){this.id=id;this.tenant=tenant;this.name=name;this.priceCents=priceCents;}
}
