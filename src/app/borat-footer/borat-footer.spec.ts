import { ComponentFixture, TestBed } from '@angular/core/testing';
import { BoratFooter } from './borat-footer';

describe('BoratFooter', () => {
  let component: BoratFooter;
  let fixture: ComponentFixture<BoratFooter>;

  beforeEach(async () => {
    await TestBed.configureTestingModule({
      imports: [BoratFooter]
    })
      .compileComponents();

    fixture = TestBed.createComponent(BoratFooter);
    component = fixture.componentInstance;
    fixture.detectChanges();
  });

  it('should create', () => {
    expect(component).toBeTruthy();
  });
});
